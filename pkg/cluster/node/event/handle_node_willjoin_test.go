package event

import (
	"context"
	"testing"
	"time"

	"github.com/WuKongIM/WuKongIM/pkg/cluster/node/clusterconfig"
	"github.com/WuKongIM/WuKongIM/pkg/cluster/node/types"
	rafttypes "github.com/WuKongIM/WuKongIM/pkg/raft/types"
	"github.com/stretchr/testify/assert"
)

// TestHandleNodeWillJoin_SingleNodeExpansion 测试单节点集群扩容场景：
// 原先 SaveConfig 在 raft pool goroutine 中同步调用 ProposeJoining(ProposeUntilApplied)，
// 导致阻塞超时。修复后 WillJoin→Joining 的转换移到 event handler 中异步处理。
func TestHandleNodeWillJoin_SingleNodeExpansion(t *testing.T) {
	const (
		node1Id = uint64(1001)
		node2Id = uint64(1002)
	)

	tt := newEventTestTransport()

	opts := clusterconfig.NewOptions(
		clusterconfig.WithNodeId(node1Id),
		clusterconfig.WithConfigPath(t.TempDir()+"/cluster.json"),
		clusterconfig.WithTransport(tt),
		clusterconfig.WithSlotCount(2),
		clusterconfig.WithSlotMaxReplicaCount(1),
		clusterconfig.WithChannelMaxReplicaCount(1),
		clusterconfig.WithPongMaxTick(10000),
	)

	cfgServer := clusterconfig.New(opts)
	tt.serverMap[node1Id] = cfgServer

	mockEvent := &mockIEvent{}
	evtServer := NewServer(mockEvent, opts, cfgServer)

	err := cfgServer.Start()
	assert.NoError(t, err)
	defer cfgServer.Stop()

	err = evtServer.Start()
	assert.NoError(t, err)
	defer evtServer.Stop()

	// 等待集群初始化完成（event handler 的 handleClusterInit 会 Propose 初始配置）
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	assert.True(t, waitInitialized(ctx, cfgServer), "集群初始化超时")

	// 确认单节点集群已就绪
	cfg := cfgServer.GetClusterConfig()
	assert.Equal(t, 1, len(cfg.Nodes))
	assert.Equal(t, node1Id, cfg.Nodes[0].Id)
	assert.True(t, len(cfg.Slots) > 0, "应有槽位")

	// 模拟新节点加入：提案一个 WillJoin 状态的节点
	err = cfgServer.ProposeJoin(&types.Node{
		Id:        node2Id,
		AllowVote: true,
		Role:      types.NodeRole_NodeRoleReplica,
		Status:    types.NodeStatus_NodeStatusWillJoin,
		Online:    true,
		CreatedAt: time.Now().Unix(),
	})
	assert.NoError(t, err)

	// 验证节点已加入配置，状态为 WillJoin
	cfg = cfgServer.GetClusterConfig()
	node2 := findNode(cfg, node2Id)
	assert.NotNil(t, node2, "Node2 应已加入配置")
	assert.Equal(t, types.NodeStatus_NodeStatusWillJoin, node2.Status)

	// 等待 event handler 将 WillJoin 转换为 Joining（handleNodeWillJoin）
	ctx, cancel = context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	assert.True(t, waitNodeStatus(ctx, cfgServer, node2Id, types.NodeStatus_NodeStatusJoining),
		"Node2 应在 event handler 中从 WillJoin 转为 Joining")

	// 等待 event handler 将 Joining 转换为 Joined（handleNodeJoining → ProposeJoined）
	ctx, cancel = context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	assert.True(t, waitNodeStatus(ctx, cfgServer, node2Id, types.NodeStatus_NodeStatusJoined),
		"Node2 应从 Joining 转为 Joined")

	// 验证最终状态：Learners 清空、MigrateFrom/MigrateTo 清零
	cfg = cfgServer.GetClusterConfig()
	assert.Empty(t, cfg.Learners, "Learners 应已清空")
	assert.Equal(t, uint64(0), cfg.MigrateFrom, "MigrateFrom 应已清零")
	assert.Equal(t, uint64(0), cfg.MigrateTo, "MigrateTo 应已清零")

	node2 = findNode(cfg, node2Id)
	assert.NotNil(t, node2)
	assert.Equal(t, types.NodeStatus_NodeStatusJoined, node2.Status)
}

// --- 测试辅助 ---

type mockIEvent struct{}

func (m *mockIEvent) OnSlotElection(slots []*types.Slot) error {
	return nil
}

type eventTestTransport struct {
	serverMap map[uint64]*clusterconfig.Server
}

func newEventTestTransport() *eventTestTransport {
	return &eventTestTransport{
		serverMap: make(map[uint64]*clusterconfig.Server),
	}
}

func (t *eventTestTransport) Send(event rafttypes.Event) {
	r, ok := t.serverMap[event.To]
	if !ok {
		return
	}
	r.StepRaftEvent(event)
}

func waitInitialized(ctx context.Context, s *clusterconfig.Server) bool {
	for {
		select {
		case <-ctx.Done():
			return false
		default:
		}
		if s.IsInitialized() && s.IsLeader() {
			return true
		}
		time.Sleep(time.Millisecond * 10)
	}
}

func waitNodeStatus(ctx context.Context, s *clusterconfig.Server, nodeId uint64, status types.NodeStatus) bool {
	for {
		select {
		case <-ctx.Done():
			return false
		default:
		}
		cfg := s.GetClusterConfig()
		if cfg != nil {
			n := findNode(cfg, nodeId)
			if n != nil && n.Status == status {
				return true
			}
		}
		time.Sleep(time.Millisecond * 10)
	}
}

func findNode(cfg *types.Config, nodeId uint64) *types.Node {
	for _, n := range cfg.Nodes {
		if n.Id == nodeId {
			return n
		}
	}
	return nil
}
