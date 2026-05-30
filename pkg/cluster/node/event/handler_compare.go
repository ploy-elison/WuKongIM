package event

import (
	"strings"

	"go.uber.org/zap"
)

func (h *handler) handleCompare() {
	if h.cfgServer.LeaderId() == 0 {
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
}
