package event

import (
	"strings"

	"go.uber.org/zap"
)

func (h *handler) handleCompare() {
	leaderId := h.cfgServer.LeaderId()
	if leaderId == 0 {
		return
	}
	localNode := h.cfgServer.Node(h.cfgOptions.NodeId)
	if localNode == nil {
		return
	}
	if strings.TrimSpace(h.cfgOptions.ApiServerAddr) != "" {
		if localNode.ApiServerAddr != h.cfgOptions.ApiServerAddr {
			err := h.cfgServer.ProposeApiServerAddr(h.cfgOptions.NodeId, h.cfgOptions.ApiServerAddr)
			if err != nil {
				h.Error("ProposeApiServerAddr failed", zap.Error(err))
				return
			}
		}
	}
	if strings.TrimSpace(h.cfgOptions.ServerAddr) != "" {
		if localNode.ClusterAddr != h.cfgOptions.ServerAddr {
			err := h.cfgServer.ProposeClusterAddr(h.cfgOptions.NodeId, h.cfgOptions.ServerAddr)
			if err != nil {
				h.Error("ProposeClusterAddr failed", zap.Error(err))
				return
			}
		}
	}
	// Only leader proposes replicaCount changes
	if leaderId == h.cfgOptions.NodeId {
		cfg := h.cfgServer.GetClusterConfig()
		if cfg != nil {
			needUpdate := false
			newCfg := cfg.Clone()
			if h.cfgOptions.SlotMaxReplicaCount > 0 && newCfg.SlotReplicaCount != h.cfgOptions.SlotMaxReplicaCount {
				h.Info("replicaCount mismatch, will propose",
					zap.Uint32("configSlotReplica", newCfg.SlotReplicaCount),
					zap.Uint32("optionsSlotReplica", h.cfgOptions.SlotMaxReplicaCount))
				newCfg.SlotReplicaCount = h.cfgOptions.SlotMaxReplicaCount
				needUpdate = true
			}
			if h.cfgOptions.ChannelMaxReplicaCount > 0 && newCfg.ChannelReplicaCount != h.cfgOptions.ChannelMaxReplicaCount {
				h.Info("replicaCount mismatch, will propose",
					zap.Uint32("configChannelReplica", newCfg.ChannelReplicaCount),
					zap.Uint32("optionsChannelReplica", h.cfgOptions.ChannelMaxReplicaCount))
				newCfg.ChannelReplicaCount = h.cfgOptions.ChannelMaxReplicaCount
				needUpdate = true
			}
			if needUpdate {
				err := h.cfgServer.ProposeConfig(newCfg)
				if err != nil {
					h.Error("ProposeConfig for replicaCount failed", zap.Error(err))
				}
			}
		}
	}
}
