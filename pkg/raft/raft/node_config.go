package raft

import (
	"errors"

	"github.com/WuKongIM/WuKongIM/pkg/raft/types"
	"github.com/WuKongIM/WuKongIM/pkg/wkutil"
	"go.uber.org/zap"
)

func (n *Node) switchConfig(newCfg types.Config) error {

	oldCfg := n.cfg
	if n.cfg.Version > newCfg.Version {
		n.Error("config version is lower than current version", zap.Uint64("newVersion", newCfg.Version), zap.Uint64("currentVersion", oldCfg.Version))
		return errors.New("config version is lower than current version")
	}

	if newCfg.Term != 0 && newCfg.Term < oldCfg.Term {
		n.Error("term is lower than current term", zap.Uint32("newTerm", newCfg.Term), zap.Uint32("currentTerm", oldCfg.Term))
		newCfg.Term = oldCfg.Term
	}

	if newCfg.Term == 0 {
		newCfg.Term = oldCfg.Term
	}

	n.votes = make(map[uint64]bool)

	effectiveNewLeader := newCfg.Leader
	if effectiveNewLeader == 0 && wkutil.ArrayContainsUint64(newCfg.Replicas, oldCfg.Leader) {
		effectiveNewLeader = oldCfg.Leader
	}

	if effectiveNewLeader != oldCfg.Leader || newCfg.Term != oldCfg.Term {
		n.replicaSync = make(map[uint64]*SyncInfo)
	} else {
		newReplicaSet := make(map[uint64]struct{}, len(newCfg.Replicas))
		for _, r := range newCfg.Replicas {
			newReplicaSet[r] = struct{}{}
		}
		for id, info := range n.replicaSync {
			if _, exists := newReplicaSet[id]; !exists {
				delete(n.replicaSync, id)
			} else {
				info.roleSwitching = false
				info.GetingLogs = false
				info.emptySyncTick = 0
				info.suspend = false
				info.SyncTick = 0
			}
		}
		for _, r := range newCfg.Replicas {
			if _, exists := n.replicaSync[r]; !exists && r != n.opts.NodeId {
				n.replicaSync[r] = &SyncInfo{}
				n.Info("switchConfig: added SyncInfo for new replica", zap.Uint64("replicaId", r), zap.Uint64s("replicas", newCfg.Replicas))
			}
		}
		n.Info("switchConfig: replicaSync state", zap.Int("syncEntries", len(n.replicaSync)), zap.Uint64s("replicas", newCfg.Replicas), zap.Uint64("effectiveLeader", effectiveNewLeader))
	}

	n.resetRandomizedElectionTimeout()

	n.cfg = newCfg
	// 比较角色是否发生变化（必须在 n.cfg = newCfg 之后，因为 BecomeLeader 等方法会写 n.cfg 的字段）
	n.roleChangeIfNeed(oldCfg, newCfg)

	return nil
}

func (n *Node) roleChangeIfNeed(oldCfg, newCfg types.Config) {
	if oldCfg.Role == types.RoleUnknown && newCfg.Role == types.RoleUnknown && len(newCfg.Replicas) > 0 {
		onlySelf := false
		if len(newCfg.Replicas) == 1 {
			if newCfg.Replicas[0] == n.opts.NodeId {
				onlySelf = true
			}
		}
		if onlySelf {

			n.BecomeLeader(newCfg.Term)
		} else {
			if len(newCfg.Replicas) > 0 {
				if newCfg.Leader != 0 && newCfg.Leader == n.opts.NodeId {
					n.BecomeLeader(newCfg.Term)
				} else if newCfg.Leader == 0 && oldCfg.Leader == n.opts.NodeId && wkutil.ArrayContainsUint64(newCfg.Replicas, n.opts.NodeId) {
					n.cfg.Role = types.RoleLeader
					n.cfg.Leader = n.opts.NodeId
				} else {
					if wkutil.ArrayContainsUint64(newCfg.Replicas, n.opts.NodeId) {
						n.BecomeFollower(newCfg.Term, newCfg.Leader)
					} else if wkutil.ArrayContainsUint64(newCfg.Learners, n.opts.NodeId) {
						n.BecomeLearner(newCfg.Term, newCfg.Leader)
					}
				}
			}
		}
		return
	}

	if oldCfg.Role != newCfg.Role || oldCfg.Leader != newCfg.Leader || oldCfg.Term != newCfg.Term {
		if oldCfg.Role != types.RoleUnknown {
			n.Debug("role change", zap.String("old", oldCfg.Role.String()), zap.String("new", newCfg.Role.String()))
		} else {
			n.Debug("role change", zap.String("new", newCfg.Role.String()))
		}

		role := newCfg.Role
		if newCfg.Role == types.RoleUnknown {
			role = oldCfg.Role
		}

		effectiveLeader := newCfg.Leader
		if effectiveLeader == 0 && oldCfg.Leader == n.opts.NodeId &&
			wkutil.ArrayContainsUint64(newCfg.Replicas, n.opts.NodeId) {
			effectiveLeader = n.opts.NodeId
		}

		if role == types.RoleLeader && effectiveLeader == n.opts.NodeId &&
			oldCfg.Role == types.RoleLeader && oldCfg.Leader == n.opts.NodeId &&
			newCfg.Term == oldCfg.Term {
			n.cfg.Role = types.RoleLeader
			n.cfg.Leader = n.opts.NodeId
			n.Info("roleChangeIfNeed: skip BecomeLeader, preserved leader state", zap.Uint64("leader", n.cfg.Leader), zap.Uint64s("replicas", newCfg.Replicas))
			return
		}

		n.Info("roleChangeIfNeed: NOT skipping", zap.String("role", role.String()), zap.Uint64("effectiveLeader", effectiveLeader), zap.Uint64("nodeId", n.opts.NodeId), zap.String("oldRole", oldCfg.Role.String()), zap.Uint64("oldLeader", oldCfg.Leader), zap.Uint32("oldTerm", oldCfg.Term), zap.Uint32("newTerm", newCfg.Term))

		if effectiveLeader == n.opts.NodeId {
			n.BecomeLeader(newCfg.Term)
			return
		}

		// If node is in replicas but inferred role is Learner, promote to Follower.
		// This happens when a Learner is promoted (removed from Learners, added to Replicas)
		// but configToRaftConfig returns Role=Unknown, so role falls back to oldRole=Learner.
		if role == types.RoleLearner && wkutil.ArrayContainsUint64(newCfg.Replicas, n.opts.NodeId) &&
			!wkutil.ArrayContainsUint64(newCfg.Learners, n.opts.NodeId) {
			n.Info("roleChangeIfNeed: promoting Learner to Follower (node in replicas, not in learners)",
				zap.Uint64("nodeId", n.opts.NodeId), zap.Uint64("effectiveLeader", effectiveLeader))
			role = types.RoleFollower
		}

		switch role {
		case types.RoleLeader:
			n.BecomeLeader(newCfg.Term)
		case types.RoleFollower:
			n.BecomeFollower(newCfg.Term, effectiveLeader)
		case types.RoleLearner:
			n.BecomeLearner(newCfg.Term, effectiveLeader)
		}
	}
}
