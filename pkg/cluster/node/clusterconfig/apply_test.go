package clusterconfig

import (
	"testing"

	pb "github.com/WuKongIM/WuKongIM/pkg/cluster/node/types"
	"github.com/WuKongIM/WuKongIM/pkg/raft/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newApplyTestServer(t *testing.T) *Server {
	t.Helper()
	opts := NewOptions(
		WithNodeId(1),
		WithConfigPath(t.TempDir()+"/cluster.json"),
	)
	return New(opts)
}

func makeConfigChangeLog(t *testing.T, index uint64, cfg *pb.Config) types.Log {
	t.Helper()
	cfgData, err := cfg.Marshal()
	require.NoError(t, err)
	cmd := NewCMD(CMDTypeConfigChange, cfgData)
	cmdBytes, err := cmd.Marshal()
	require.NoError(t, err)
	return types.Log{Index: index, Term: 1, Data: cmdBytes}
}

func makeNodeJoinLog(t *testing.T, index uint64, node *pb.Node) types.Log {
	t.Helper()
	data, err := node.Marshal()
	require.NoError(t, err)
	cmd := NewCMD(CMDTypeNodeJoin, data)
	cmdBytes, err := cmd.Marshal()
	require.NoError(t, err)
	return types.Log{Index: index, Term: 1, Data: cmdBytes}
}

func makeCmdLog(t *testing.T, index uint64, cmdType CMDType, data []byte) types.Log {
	t.Helper()
	cmd := NewCMD(cmdType, data)
	cmdBytes, err := cmd.Marshal()
	require.NoError(t, err)
	return types.Log{Index: index, Term: 1, Data: cmdBytes}
}

func TestApplyNodeJoin_PreservesExistingNodeMetadata(t *testing.T) {
	s := newApplyTestServer(t)

	initCfg := &pb.Config{
		Nodes: []*pb.Node{
			{
				Id:            1,
				ClusterAddr:   "tcp://10.0.0.1:11110",
				ApiServerAddr: "http://10.0.0.1:5001",
				AllowVote:     true,
				Role:          pb.NodeRole_NodeRoleReplica,
				Status:        pb.NodeStatus_NodeStatusJoined,
				Online:        true,
			},
		},
		SlotCount:        2,
		SlotReplicaCount: 1,
	}

	err := s.applyLog(makeConfigChangeLog(t, 1, initCfg))
	require.NoError(t, err)

	n1 := s.Node(1)
	assert.Equal(t, "tcp://10.0.0.1:11110", n1.ClusterAddr)
	assert.Equal(t, "http://10.0.0.1:5001", n1.ApiServerAddr)

	err = s.applyLog(makeNodeJoinLog(t, 2, &pb.Node{
		Id:        2,
		AllowVote: true,
		Role:      pb.NodeRole_NodeRoleReplica,
		Status:    pb.NodeStatus_NodeStatusWillJoin,
		Online:    true,
	}))
	require.NoError(t, err)

	n1After := s.Node(1)
	assert.Equal(t, "tcp://10.0.0.1:11110", n1After.ClusterAddr, "Node1 ClusterAddr must be preserved after Node2 joins")
	assert.Equal(t, "http://10.0.0.1:5001", n1After.ApiServerAddr, "Node1 ApiServerAddr must be preserved after Node2 joins")

	n2 := s.Node(2)
	assert.NotNil(t, n2, "Node2 should exist after join")
}

func TestApplyNodeJoinForExistingNode_PreservesMetadata(t *testing.T) {
	s := newApplyTestServer(t)

	initCfg := &pb.Config{
		Nodes: []*pb.Node{
			{
				Id:            1001,
				ClusterAddr:   "tcp://10.0.0.1:11110",
				ApiServerAddr: "http://10.0.0.1:5001",
				AllowVote:     true,
				Role:          pb.NodeRole_NodeRoleReplica,
				Status:        pb.NodeStatus_NodeStatusJoined,
				Online:        true,
			},
		},
		SlotCount:        2,
		SlotReplicaCount: 1,
	}

	err := s.applyLog(makeConfigChangeLog(t, 1, initCfg))
	require.NoError(t, err)

	apiData, err := EncodeApiServerAddrChange(1001, "http://10.0.0.1:5001")
	require.NoError(t, err)
	err = s.applyLog(makeCmdLog(t, 2, CMDTypeConfigApiServerAddrChange, apiData))
	require.NoError(t, err)

	err = s.applyLog(makeNodeJoinLog(t, 3, &pb.Node{
		Id:          1001,
		ClusterAddr: "tcp://10.0.0.1:11110",
		AllowVote:   true,
		Role:        pb.NodeRole_NodeRoleReplica,
		Status:      pb.NodeStatus_NodeStatusWillJoin,
		Online:      true,
	}))
	require.NoError(t, err)

	n := s.Node(1001)
	assert.Equal(t, "http://10.0.0.1:5001", n.ApiServerAddr, "ApiServerAddr lost after re-join")
	assert.Equal(t, "tcp://10.0.0.1:11110", n.ClusterAddr, "ClusterAddr lost after re-join")
}

func TestApplyClusterAddrChange(t *testing.T) {
	s := newApplyTestServer(t)

	initCfg := &pb.Config{
		Nodes: []*pb.Node{
			{
				Id:          1001,
				ClusterAddr: "tcp://10.0.0.1:11110",
				AllowVote:   true,
				Role:        pb.NodeRole_NodeRoleReplica,
				Status:      pb.NodeStatus_NodeStatusJoined,
			},
		},
		SlotCount:        2,
		SlotReplicaCount: 1,
	}

	err := s.applyLog(makeConfigChangeLog(t, 1, initCfg))
	require.NoError(t, err)

	addrData, err := EncodeClusterAddrChange(1001, "tcp://10.0.0.2:11110")
	require.NoError(t, err)
	err = s.applyLog(makeCmdLog(t, 2, CMDTypeNodeClusterAddrChange, addrData))
	require.NoError(t, err)

	n := s.Node(1001)
	assert.Equal(t, "tcp://10.0.0.2:11110", n.ClusterAddr)
}

func TestApplySequence_MetadataConsistency(t *testing.T) {
	s := newApplyTestServer(t)

	initCfg := &pb.Config{
		Nodes: []*pb.Node{
			{
				Id:            1001,
				ClusterAddr:   "tcp://10.0.0.1:11110",
				ApiServerAddr: "http://10.0.0.1:5001",
				AllowVote:     true,
				Role:          pb.NodeRole_NodeRoleReplica,
				Status:        pb.NodeStatus_NodeStatusJoined,
				Online:        true,
			},
		},
		SlotCount:        2,
		SlotReplicaCount: 1,
	}

	err := s.applyLog(makeConfigChangeLog(t, 1, initCfg))
	require.NoError(t, err)

	offlineData, err := EncodeNodeOnlineStatusChange(1001, false)
	require.NoError(t, err)
	err = s.applyLog(makeCmdLog(t, 2, CMDTypeNodeOnlineStatusChange, offlineData))
	require.NoError(t, err)

	err = s.applyLog(makeNodeJoinLog(t, 3, &pb.Node{
		Id:          1002,
		ClusterAddr: "tcp://10.0.0.2:11110",
		AllowVote:   true,
		Role:        pb.NodeRole_NodeRoleReplica,
		Status:      pb.NodeStatus_NodeStatusWillJoin,
		Online:      true,
	}))
	require.NoError(t, err)

	onlineData, err := EncodeNodeOnlineStatusChange(1001, true)
	require.NoError(t, err)
	err = s.applyLog(makeCmdLog(t, 4, CMDTypeNodeOnlineStatusChange, onlineData))
	require.NoError(t, err)

	apiData, err := EncodeApiServerAddrChange(1002, "http://10.0.0.2:5001")
	require.NoError(t, err)
	err = s.applyLog(makeCmdLog(t, 5, CMDTypeConfigApiServerAddrChange, apiData))
	require.NoError(t, err)

	n1 := s.Node(1001)
	assert.Equal(t, "tcp://10.0.0.1:11110", n1.ClusterAddr, "Node1001 ClusterAddr lost")
	assert.Equal(t, "http://10.0.0.1:5001", n1.ApiServerAddr, "Node1001 ApiServerAddr lost")
	assert.True(t, n1.Online)

	n2 := s.Node(1002)
	assert.Equal(t, "tcp://10.0.0.2:11110", n2.ClusterAddr)
	assert.Equal(t, "http://10.0.0.2:5001", n2.ApiServerAddr)
}

func TestEncodeDecodeClusterAddrChange(t *testing.T) {
	data, err := EncodeClusterAddrChange(1001, "tcp://10.0.0.1:11110")
	require.NoError(t, err)

	nodeId, addr, err := DecodeClusterAddrChange(data)
	require.NoError(t, err)
	assert.Equal(t, uint64(1001), nodeId)
	assert.Equal(t, "tcp://10.0.0.1:11110", addr)
}
