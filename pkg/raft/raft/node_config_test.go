package raft

import (
	"testing"

	"github.com/WuKongIM/WuKongIM/pkg/raft/types"
	"github.com/stretchr/testify/assert"
)

func TestSwitchConfig_LowerVersion_Rejected(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 3, 2)
	n.cfg.Version = 5
	err := n.switchConfig(types.Config{Version: 3, Replicas: []uint64{1, 2}})
	assert.Error(t, err)
}

func TestSwitchConfig_HigherVersion_Accepted(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 3, 2)
	n.cfg.Version = 1
	err := n.switchConfig(types.Config{
		Version:  2,
		Term:     3,
		Replicas: []uint64{1, 2, 3, 4},
		Role:     types.RoleFollower,
		Leader:   2,
	})
	assert.NoError(t, err)
	assert.Equal(t, 4, len(n.cfg.Replicas))
}

func TestSwitchConfig_LowerTerm_KeepsCurrentTerm(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 5, 2)
	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3, // lower than current term 5
		Replicas: []uint64{1, 2, 3},
		Role:     types.RoleFollower,
		Leader:   2,
	})
	assert.NoError(t, err)
	assert.Equal(t, uint32(5), n.cfg.Term)
}

func TestSwitchConfig_ZeroTerm_KeepsCurrentTerm(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 5, 2)
	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     0,
		Replicas: []uint64{1, 2, 3},
		Role:     types.RoleFollower,
		Leader:   2,
	})
	assert.NoError(t, err)
	assert.Equal(t, uint32(5), n.cfg.Term)
}

func TestRoleChangeIfNeed_BothUnknown_OnlySelf_BecomeLeader(t *testing.T) {
	n := newTestNode(1, []uint64{})
	oldCfg := types.Config{Role: types.RoleUnknown}
	newCfg := types.Config{
		Role:     types.RoleUnknown,
		Replicas: []uint64{1},
		Term:     1,
	}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
}

func TestRoleChangeIfNeed_BothUnknown_MultiNode_LeaderSelf_BecomeLeader(t *testing.T) {
	n := newTestNode(1, []uint64{})
	oldCfg := types.Config{Role: types.RoleUnknown}
	newCfg := types.Config{
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2, 3},
		Leader:   1,
		Term:     1,
	}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
}

func TestRoleChangeIfNeed_BothUnknown_MultiNode_NotLeader_BecomeFollower(t *testing.T) {
	n := newTestNode(1, []uint64{})
	oldCfg := types.Config{Role: types.RoleUnknown}
	newCfg := types.Config{
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2, 3},
		Leader:   2,
		Term:     1,
	}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, types.RoleFollower, n.cfg.Role)
}

func TestRoleChangeIfNeed_BothUnknown_Learner(t *testing.T) {
	n := newTestNode(1, []uint64{})
	oldCfg := types.Config{Role: types.RoleUnknown}
	newCfg := types.Config{
		Role:     types.RoleUnknown,
		Replicas: []uint64{2, 3},
		Learners: []uint64{1},
		Leader:   2,
		Term:     1,
	}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, types.RoleLearner, n.cfg.Role)
}

func TestRoleChangeIfNeed_RoleChanged_FollowerToLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 3, 2)
	oldCfg := types.Config{Role: types.RoleFollower, Leader: 2, Term: 3}
	newCfg := types.Config{Role: types.RoleFollower, Leader: 1, Term: 3}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
}

func TestRoleChangeIfNeed_RoleChanged_LeaderToFollower(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	oldCfg := types.Config{Role: types.RoleLeader, Leader: 1, Term: 3}
	newCfg := types.Config{Role: types.RoleFollower, Leader: 2, Term: 4}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, types.RoleFollower, n.cfg.Role)
}

func TestRoleChangeIfNeed_TermChanged(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 3, 2)
	oldCfg := types.Config{Role: types.RoleFollower, Leader: 2, Term: 3}
	newCfg := types.Config{Role: types.RoleFollower, Leader: 2, Term: 5}
	n.roleChangeIfNeed(oldCfg, newCfg)
	assert.Equal(t, uint32(5), n.cfg.Term)
}

func TestSwitchConfig_LeaderNotOverridden_WhenNewCfgHasZeroLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1})
	makeLeader(n, 3)

	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2},
	})
	assert.NoError(t, err)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
}

func TestSwitchConfig_FollowerPreserved_WhenNewCfgHasLeader(t *testing.T) {
	n := newTestNode(2, []uint64{1, 2})
	makeFollower(n, 3, 1)

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   1,
		Role:     types.RoleFollower,
		Replicas: []uint64{1, 2},
	})
	assert.NoError(t, err)
	assert.Equal(t, types.RoleFollower, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
}

func TestSwitchConfig_LeaderHeartbeat_AfterConfigChange(t *testing.T) {
	n := newTestNode(1, []uint64{1})
	makeLeader(n, 3)

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2, 3},
	})
	assert.NoError(t, err)
	assert.True(t, n.IsLeader())

	// sendPing is a no-op when IsLeader() is false; verify it produces events
	n.sendPing(All)
	events := collectEvents(n)
	pingCount := 0
	for _, e := range events {
		if e.Type == types.Ping {
			pingCount++
		}
	}
	assert.Equal(t, 2, pingCount, "leader should send pings to 2 other replicas")
}

func TestSwitchConfig_ReplicaExpansion_LeaderStable(t *testing.T) {
	n := newTestNode(1, []uint64{1})
	makeLeader(n, 3)

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2},
	})
	assert.NoError(t, err)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
	assert.Equal(t, []uint64{1, 2}, n.cfg.Replicas)
}

func TestSwitchConfig_ReplicaSync_PreservedWhenLeaderUnchanged(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 10, StoredIndex: 8, SyncTick: 5, GetingLogs: true, roleSwitching: true, emptySyncTick: 3, suspend: true}
	n.replicaSync[3] = &SyncInfo{LastSyncIndex: 15, StoredIndex: 12}

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   1,
		Role:     types.RoleLeader,
		Replicas: []uint64{1, 2, 3},
	})
	assert.NoError(t, err)

	assert.Equal(t, uint64(10), n.replicaSync[2].LastSyncIndex)
	assert.Equal(t, uint64(8), n.replicaSync[2].StoredIndex)
	assert.Equal(t, uint64(15), n.replicaSync[3].LastSyncIndex)
	assert.Equal(t, uint64(12), n.replicaSync[3].StoredIndex)

	assert.Equal(t, 0, n.replicaSync[2].SyncTick)
	assert.False(t, n.replicaSync[2].GetingLogs)
	assert.False(t, n.replicaSync[2].roleSwitching)
	assert.Equal(t, 0, n.replicaSync[2].emptySyncTick)
	assert.False(t, n.replicaSync[2].suspend)
}

func TestSwitchConfig_ReplicaSync_RemovedReplicaCleaned(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 10, StoredIndex: 8}
	n.replicaSync[3] = &SyncInfo{LastSyncIndex: 15, StoredIndex: 12}

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   1,
		Role:     types.RoleLeader,
		Replicas: []uint64{1, 2},
	})
	assert.NoError(t, err)

	assert.Contains(t, n.replicaSync, uint64(2))
	assert.NotContains(t, n.replicaSync, uint64(3))
}

func TestSwitchConfig_ReplicaSync_ClearedOnLeaderChange(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 10, StoredIndex: 8}
	n.replicaSync[3] = &SyncInfo{LastSyncIndex: 15, StoredIndex: 12}

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   2,
		Role:     types.RoleFollower,
		Replicas: []uint64{1, 2, 3},
	})
	assert.NoError(t, err)
	assert.Empty(t, n.replicaSync)
}

func TestSwitchConfig_ReplicaSync_ClearedOnTermChange(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 10, StoredIndex: 8}

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     5,
		Leader:   1,
		Role:     types.RoleLeader,
		Replicas: []uint64{1, 2, 3},
	})
	assert.NoError(t, err)
	assert.Empty(t, n.replicaSync)
}

func TestSwitchConfig_ReplicaSync_PreservedWithZeroLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 10, StoredIndex: 8}
	n.replicaSync[3] = &SyncInfo{LastSyncIndex: 15, StoredIndex: 12}

	n.cfg.Role = types.RoleUnknown

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2, 3},
	})
	assert.NoError(t, err)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
	assert.Equal(t, uint64(10), n.replicaSync[2].LastSyncIndex)
	assert.Equal(t, uint64(8), n.replicaSync[2].StoredIndex)
	assert.Equal(t, uint64(15), n.replicaSync[3].LastSyncIndex)
	assert.Equal(t, uint64(12), n.replicaSync[3].StoredIndex)
}

func TestSwitchConfig_NoUnnecessaryBecomeLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 20, StoredIndex: 18}

	n.cfg.Role = types.RoleUnknown

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2, 3},
	})
	assert.NoError(t, err)

	assert.Len(t, n.replicaSync, 2)
	assert.Equal(t, uint64(20), n.replicaSync[2].LastSyncIndex)
	assert.Equal(t, uint64(18), n.replicaSync[2].StoredIndex)
	assert.NotNil(t, n.replicaSync[3], "new replica 3 should have SyncInfo entry")
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
}

func TestRoleChangeIfNeed_LeaderUnchanged_SameTerm_SkipBecomeLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 30, StoredIndex: 25}

	oldCfg := types.Config{Role: types.RoleLeader, Leader: 1, Term: 3, Replicas: []uint64{1, 2, 3}}
	newCfg := types.Config{Role: types.RoleUnknown, Leader: 1, Term: 3, Replicas: []uint64{1, 2, 3}}
	n.roleChangeIfNeed(oldCfg, newCfg)

	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
	assert.Equal(t, uint64(30), n.replicaSync[2].LastSyncIndex, "replicaSync should be preserved")
}

func TestRoleChangeIfNeed_LeaderUnchanged_DifferentTerm_CallsBecomeLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeLeader(n, 3)
	n.replicaSync[2] = &SyncInfo{LastSyncIndex: 30, StoredIndex: 25}

	oldCfg := types.Config{Role: types.RoleLeader, Leader: 1, Term: 3, Replicas: []uint64{1, 2, 3}}
	newCfg := types.Config{Role: types.RoleUnknown, Leader: 1, Term: 5, Replicas: []uint64{1, 2, 3}}
	n.roleChangeIfNeed(oldCfg, newCfg)

	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
	assert.Equal(t, uint32(5), n.cfg.Term)
}

func TestRoleChangeIfNeed_FollowerPromotedToLeader(t *testing.T) {
	n := newTestNode(1, []uint64{1, 2, 3})
	makeFollower(n, 3, 2)

	oldCfg := types.Config{Role: types.RoleFollower, Leader: 2, Term: 3, Replicas: []uint64{1, 2, 3}}
	newCfg := types.Config{Role: types.RoleUnknown, Leader: 1, Term: 3, Replicas: []uint64{1, 2, 3}}
	n.roleChangeIfNeed(oldCfg, newCfg)

	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)
}

func TestSwitchConfig_NewReplica_GetsSyncInfo(t *testing.T) {
	n := newTestNode(1, []uint64{1})
	makeLeader(n, 3)

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2},
	})
	assert.NoError(t, err)
	assert.Contains(t, n.replicaSync, uint64(2), "new replica should have a SyncInfo entry")
	assert.NotNil(t, n.replicaSync[2])
}

func TestSwitchConfig_LeaderToUnknown_NoReset(t *testing.T) {
	// Simulate: Node 1 is leader, ConfChange arrives with Role=Unknown, Leader=0
	// but Node 1 is still in Replicas → should NOT call BecomeLeader (no reset)
	n := newTestNode(1, []uint64{1})
	makeLeader(n, 3)

	// Pre-populate replicaSync for replica 2
	n.replicaSync[2] = &SyncInfo{
		LastSyncIndex: 50,
		StoredIndex:   45,
	}

	err := n.switchConfig(types.Config{
		Version:  1,
		Term:     3,
		Leader:   0,
		Role:     types.RoleUnknown,
		Replicas: []uint64{1, 2},
	})
	assert.NoError(t, err)
	assert.Equal(t, types.RoleLeader, n.cfg.Role)
	assert.Equal(t, uint64(1), n.cfg.Leader)

	// replicaSync should be preserved (not cleared by BecomeLeader.reset())
	assert.NotNil(t, n.replicaSync[2], "replicaSync for replica 2 should be preserved")
	assert.Equal(t, uint64(50), n.replicaSync[2].LastSyncIndex)
	assert.Equal(t, uint64(45), n.replicaSync[2].StoredIndex)
}
