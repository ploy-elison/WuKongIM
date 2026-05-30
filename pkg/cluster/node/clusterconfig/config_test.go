package clusterconfig

import (
	"testing"

	"github.com/WuKongIM/WuKongIM/pkg/cluster/node/types"
	"github.com/stretchr/testify/assert"
)

func TestAddOrUpdateNode_PreservesApiServerAddr(t *testing.T) {
	opts := NewOptions(WithConfigPath(t.TempDir() + "/cluster.json"))
	cfg := NewConfig(opts)

	cfg.addOrUpdateNode(&types.Node{
		Id:            1001,
		ClusterAddr:   "tcp://10.0.0.1:11110",
		ApiServerAddr: "http://10.0.0.1:5001",
		AllowVote:     true,
		Role:          types.NodeRole_NodeRoleReplica,
		Status:        types.NodeStatus_NodeStatusJoined,
		Online:        true,
	})

	cfg.addOrUpdateNode(&types.Node{
		Id:        1001,
		AllowVote: true,
		Role:      types.NodeRole_NodeRoleReplica,
		Status:    types.NodeStatus_NodeStatusWillJoin,
		Online:    true,
	})

	n := cfg.node(1001)
	assert.NotNil(t, n)
	assert.Equal(t, "http://10.0.0.1:5001", n.ApiServerAddr)
	assert.Equal(t, "tcp://10.0.0.1:11110", n.ClusterAddr)
}

func TestAddOrUpdateNode_PreservesClusterAddr(t *testing.T) {
	opts := NewOptions(WithConfigPath(t.TempDir() + "/cluster.json"))
	cfg := NewConfig(opts)

	cfg.addOrUpdateNode(&types.Node{
		Id:            1001,
		ClusterAddr:   "tcp://10.0.0.1:11110",
		ApiServerAddr: "http://10.0.0.1:5001",
		AllowVote:     true,
		Role:          types.NodeRole_NodeRoleReplica,
		Status:        types.NodeStatus_NodeStatusJoined,
	})

	cfg.addOrUpdateNode(&types.Node{
		Id:        1001,
		AllowVote: true,
		Role:      types.NodeRole_NodeRoleReplica,
		Status:    types.NodeStatus_NodeStatusWillJoin,
	})

	n := cfg.node(1001)
	assert.NotNil(t, n)
	assert.Equal(t, "tcp://10.0.0.1:11110", n.ClusterAddr)
	assert.Equal(t, "http://10.0.0.1:5001", n.ApiServerAddr)
}

func TestAddOrUpdateNode_OverridesNonEmptyValues(t *testing.T) {
	opts := NewOptions(WithConfigPath(t.TempDir() + "/cluster.json"))
	cfg := NewConfig(opts)

	cfg.addOrUpdateNode(&types.Node{
		Id:            1001,
		ClusterAddr:   "tcp://10.0.0.1:11110",
		ApiServerAddr: "http://10.0.0.1:5001",
		AllowVote:     true,
		Role:          types.NodeRole_NodeRoleReplica,
		Status:        types.NodeStatus_NodeStatusJoined,
	})

	cfg.addOrUpdateNode(&types.Node{
		Id:            1001,
		ClusterAddr:   "tcp://10.0.0.2:11110",
		ApiServerAddr: "http://10.0.0.2:5001",
		AllowVote:     true,
		Role:          types.NodeRole_NodeRoleReplica,
		Status:        types.NodeStatus_NodeStatusJoined,
	})

	n := cfg.node(1001)
	assert.NotNil(t, n)
	assert.Equal(t, "tcp://10.0.0.2:11110", n.ClusterAddr)
	assert.Equal(t, "http://10.0.0.2:5001", n.ApiServerAddr)
}

func TestAddOrUpdateNode_DoesNotAffectOtherNodes(t *testing.T) {
	opts := NewOptions(WithConfigPath(t.TempDir() + "/cluster.json"))
	cfg := NewConfig(opts)

	cfg.addOrUpdateNode(&types.Node{
		Id:            1001,
		ClusterAddr:   "tcp://10.0.0.1:11110",
		ApiServerAddr: "http://10.0.0.1:5001",
		AllowVote:     true,
		Role:          types.NodeRole_NodeRoleReplica,
		Status:        types.NodeStatus_NodeStatusJoined,
	})

	cfg.addOrUpdateNode(&types.Node{
		Id:          1002,
		ClusterAddr: "tcp://10.0.0.2:11110",
		AllowVote:   true,
		Role:        types.NodeRole_NodeRoleReplica,
		Status:      types.NodeStatus_NodeStatusWillJoin,
	})

	n1 := cfg.node(1001)
	assert.Equal(t, "http://10.0.0.1:5001", n1.ApiServerAddr)
	assert.Equal(t, "tcp://10.0.0.1:11110", n1.ClusterAddr)

	n2 := cfg.node(1002)
	assert.Equal(t, "", n2.ApiServerAddr)
	assert.Equal(t, "tcp://10.0.0.2:11110", n2.ClusterAddr)
}

func TestUpdateNode_PreservesMetadata(t *testing.T) {
	opts := NewOptions(WithConfigPath(t.TempDir() + "/cluster.json"))
	cfg := NewConfig(opts)

	cfg.addOrUpdateNode(&types.Node{
		Id:            1001,
		ClusterAddr:   "tcp://10.0.0.1:11110",
		ApiServerAddr: "http://10.0.0.1:5001",
		AllowVote:     true,
		Role:          types.NodeRole_NodeRoleReplica,
		Status:        types.NodeStatus_NodeStatusJoined,
	})

	cfg.updateNode(&types.Node{
		Id:     1001,
		Status: types.NodeStatus_NodeStatusWillJoin,
	})

	n := cfg.node(1001)
	assert.NotNil(t, n)
	assert.Equal(t, "http://10.0.0.1:5001", n.ApiServerAddr)
	assert.Equal(t, "tcp://10.0.0.1:11110", n.ClusterAddr)
}

func TestUpdateClusterAddr(t *testing.T) {
	opts := NewOptions(WithConfigPath(t.TempDir() + "/cluster.json"))
	cfg := NewConfig(opts)

	cfg.addOrUpdateNode(&types.Node{
		Id:          1001,
		ClusterAddr: "tcp://10.0.0.1:11110",
	})

	cfg.updateClusterAddr(1001, "tcp://10.0.0.2:11110")
	n := cfg.node(1001)
	assert.Equal(t, "tcp://10.0.0.2:11110", n.ClusterAddr)
}
