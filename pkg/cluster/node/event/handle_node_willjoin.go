package event

import "github.com/WuKongIM/WuKongIM/pkg/cluster/node/types"

// handleNodeWillJoin 处理 WillJoin 状态的节点，将其转换为 Joining 状态。
// 原先此逻辑在 raft Storage.SaveConfig 回调中同步调用 ProposeJoining，
// 会导致 raft pool goroutine 内阻塞等待 ProposeUntilApplied，引发超时。
// 现在移至 event handler 中异步处理。
func (s *Server) handleNodeWillJoin() error {
	for _, node := range s.cfgServer.Nodes() {
		if node.Status == types.NodeStatus_NodeStatusWillJoin {
			err := s.cfgServer.ProposeJoining(node.Id)
			if err != nil {
				return err
			}
		}
	}
	return nil
}
