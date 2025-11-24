## Overview

This document outlines the architecture, implementation, and testing strategy for building a distributed version of VectorXLite using HashiCorp Raft consensus.

## Architecture

### Component Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Client Application                          │
│                    (Go Client SDK with Cluster Support)             │
└─────────────────────────────────────┬───────────────────────────────┘
                                      │
                    ┌─────────────────┼─────────────────┐
                    │                 │                 │
                    ▼                 ▼                 ▼
┌─────────────────────────┐ ┌─────────────────────────┐ ┌─────────────────────────┐
│       Node 1 (Leader)   │ │      Node 2 (Follower)  │ │      Node 3 (Follower)  │
│ ┌─────────────────────┐ │ │ ┌─────────────────────┐ │ │ ┌─────────────────────┐ │
│ │   Raft Proxy (Go)   │ │ │ │   Raft Proxy (Go)   │ │ │ │   Raft Proxy (Go)   │ │
│ │  - Cluster API      │ │ │ │  - Cluster API      │ │ │ │  - Cluster API      │ │
│ │  - FSM Impl         │ │ │ │  - FSM Impl         │ │ │ │  - FSM Impl         │ │
│ │  - Leader Forward   │ │ │ │  - Leader Forward   │ │ │ │  - Leader Forward   │ │
│ └─────────┬───────────┘ │ │ └─────────┬───────────┘ │ │ └─────────┬───────────┘ │
│           │             │ │           │             │ │           │             │
│           ▼             │ │           ▼             │ │           ▼             │
│ ┌─────────────────────┐ │ │ ┌─────────────────────┐ │ │ ┌─────────────────────┐ │
│ │  VectorXLite (Rust) │ │ │ │  VectorXLite (Rust) │ │ │ │  VectorXLite (Rust) │ │
│ │  - gRPC Server      │ │ │ │  - gRPC Server      │ │ │ │  - gRPC Server      │ │
│ │  - SQLite + HNSW    │ │ │ │  - SQLite + HNSW    │ │ │ │  - SQLite + HNSW    │ │
│ │  - Snapshot API     │ │ │ │  - Snapshot API     │ │ │ │  - Snapshot API     │ │
│ └─────────────────────┘ │ │ └─────────────────────┘ │ │ └─────────────────────┘ │
└─────────────────────────┘ └─────────────────────────┘ └─────────────────────────┘
              ▲                         ▲                         ▲
              └─────────────────────────┼─────────────────────────┘
                                        │
                            Raft Consensus Protocol
                        (Log Replication, Leader Election)
```

### Design Principles

1. **Sidecar Pattern**: Each Rust VectorXLite instance has a Go Raft proxy sidecar
2. **Leader-Based Writes**: All writes go through the Raft leader
3. **Local Reads**: Read operations can be served by any node (eventual consistency) or leader-only (strong consistency)
4. **Snapshot-Based Recovery**: Use existing snapshot API for follower catch-up and Raft snapshots

## Implementation Components

### 1. Raft Proxy Service (Go)

Location: `/home/akash/Dev/vector_xlite_raft/proxy/`

```go
// proxy/service.go
package proxy

// RaftProxy wraps HashiCorp Raft with VectorXLite FSM
type RaftProxy struct {
    raft          *raft.Raft
    fsm           *VectorXLiteFSM
    vectorClient  *client.Client  // Go client to local VectorXLite
    clusterConfig *ClusterConfig
    leaderCh      <-chan bool
}

// ClusterConfig holds cluster-wide configuration
type ClusterConfig struct {
    NodeID        string
    RaftAddr      string     // Raft peer communication (TCP)
    ClientAddr    string     // Client-facing gRPC
    VectorAddr    string     // Local VectorXLite gRPC
    DataDir       string
    Peers         []PeerConfig
}

type PeerConfig struct {
    NodeID   string
    RaftAddr string
}
```

### 2. FSM Implementation (Go)

```go
// proxy/fsm.go
package proxy

import (
    "io"
    "github.com/hashicorp/raft"
    client "github.com/uttom-akash/vector-xlite/go_grpc_client/client"
    types "github.com/uttom-akash/vector-xlite/go_grpc_client/types"
)

// VectorXLiteFSM implements raft.FSM for VectorXLite
type VectorXLiteFSM struct {
    vectorClient *client.Client
}

// Apply applies a Raft log entry to the VectorXLite database
func (f *VectorXLiteFSM) Apply(log *raft.Log) interface{} {
    var cmd Command
    if err := json.Unmarshal(log.Data, &cmd); err != nil {
        return &ApplyResult{Error: err}
    }

    ctx := context.Background()
    switch cmd.Type {
    case CmdCreateCollection:
        return f.applyCreateCollection(ctx, cmd.Payload)
    case CmdInsert:
        return f.applyInsert(ctx, cmd.Payload)
    case CmdDelete:
        return f.applyDelete(ctx, cmd.Payload)
    case CmdUpdate:
        return f.applyUpdate(ctx, cmd.Payload)
    default:
        return &ApplyResult{Error: ErrUnknownCommand}
    }
}

// Snapshot returns an FSMSnapshot for Raft snapshot support
func (f *VectorXLiteFSM) Snapshot() (raft.FSMSnapshot, error) {
    ctx := context.Background()

    // Export snapshot from VectorXLite
    req := types.NewExportSnapshotRequestBuilder().
        ChunkSize(256 * 1024).
        IncludeIndexFiles(true).
        Build()

    collector, err := f.vectorClient.ExportSnapshotSync(ctx, req)
    if err != nil {
        return nil, err
    }

    return &VectorXLiteSnapshot{collector: collector}, nil
}

// Restore restores the FSM from a snapshot
func (f *VectorXLiteFSM) Restore(rc io.ReadCloser) error {
    // Read all chunks from the snapshot reader
    chunks, err := readSnapshotChunks(rc)
    if err != nil {
        return err
    }

    ctx := context.Background()
    _, err = f.vectorClient.ImportSnapshot(ctx, chunks)
    return err
}

// VectorXLiteSnapshot implements raft.FSMSnapshot
type VectorXLiteSnapshot struct {
    collector *types.SnapshotCollector
}

func (s *VectorXLiteSnapshot) Persist(sink raft.SnapshotSink) error {
    // Write snapshot data to sink
    if err := writeSnapshotToSink(sink, s.collector); err != nil {
        sink.Cancel()
        return err
    }
    return sink.Close()
}

func (s *VectorXLiteSnapshot) Release() {}
```

### 3. Command Types

```go
// proxy/commands.go
package proxy

type CommandType int

const (
    CmdCreateCollection CommandType = iota + 1
    CmdInsert
    CmdDelete
    CmdUpdate
    CmdDropCollection
)

type Command struct {
    Type    CommandType     `json:"type"`
    Payload json.RawMessage `json:"payload"`
}

// CreateCollectionPayload for collection creation
type CreateCollectionPayload struct {
    CollectionName     string `json:"collection_name"`
    VectorDimension    int32  `json:"vector_dimension"`
    Distance           string `json:"distance"`
    PayloadTableSchema string `json:"payload_table_schema"`
}

// InsertPayload for vector insertion
type InsertPayload struct {
    CollectionName     string    `json:"collection_name"`
    ID                 int64     `json:"id"`
    Vector             []float32 `json:"vector"`
    PayloadInsertQuery string    `json:"payload_insert_query"`
}

// ApplyResult is returned from FSM.Apply
type ApplyResult struct {
    Data  interface{} `json:"data,omitempty"`
    Error error       `json:"error,omitempty"`
}
```

### 4. Cluster API (gRPC)

```protobuf
// proto/cluster.proto
syntax = "proto3";
package vectorxlite.cluster;
option go_package = "github.com/uttom-akash/vector-xlite/cluster/pb";

service ClusterService {
    // Write operations (forwarded to leader)
    rpc CreateCollection(CreateCollectionRequest) returns (CreateCollectionResponse);
    rpc Insert(InsertRequest) returns (InsertResponse);
    rpc Delete(DeleteRequest) returns (DeleteResponse);

    // Read operations (local or leader)
    rpc Search(SearchRequest) returns (SearchResponse);

    // Cluster management
    rpc GetClusterInfo(GetClusterInfoRequest) returns (ClusterInfoResponse);
    rpc JoinCluster(JoinClusterRequest) returns (JoinClusterResponse);
    rpc LeaveCluster(LeaveClusterRequest) returns (LeaveClusterResponse);
}

message ClusterInfoResponse {
    string leader_id = 1;
    string leader_addr = 2;
    repeated NodeInfo nodes = 3;
    string state = 4;  // "leader", "follower", "candidate"
}

message NodeInfo {
    string node_id = 1;
    string addr = 2;
    string state = 3;
    bool is_voter = 4;
}
```

### 5. Leader Forwarding

```go
// proxy/cluster_service.go
package proxy

type ClusterService struct {
    proxy *RaftProxy
    pb.UnimplementedClusterServiceServer
}

func (s *ClusterService) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
    // If not leader, forward to leader
    if s.proxy.raft.State() != raft.Leader {
        leaderAddr, _ := s.proxy.raft.LeaderWithID()
        if leaderAddr == "" {
            return nil, ErrNoLeader
        }
        return s.forwardToLeader(ctx, leaderAddr, "Insert", req)
    }

    // Create command
    payload, _ := json.Marshal(&InsertPayload{
        CollectionName:     req.CollectionName,
        ID:                 req.Id,
        Vector:             req.Vector,
        PayloadInsertQuery: req.PayloadInsertQuery,
    })

    cmd := Command{Type: CmdInsert, Payload: payload}
    cmdBytes, _ := json.Marshal(cmd)

    // Apply through Raft
    future := s.proxy.raft.Apply(cmdBytes, 10*time.Second)
    if err := future.Error(); err != nil {
        return nil, err
    }

    result := future.Response().(*ApplyResult)
    if result.Error != nil {
        return nil, result.Error
    }

    return &pb.InsertResponse{Success: true}, nil
}

func (s *ClusterService) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
    // Reads can be local (eventual consistency) or forwarded to leader
    if req.StrongConsistency && s.proxy.raft.State() != raft.Leader {
        leaderAddr, _ := s.proxy.raft.LeaderWithID()
        return s.forwardToLeader(ctx, leaderAddr, "Search", req)
    }

    // Perform local search via VectorXLite client
    searchReq, _ := types.NewSearchPointBuilder().
        CollectionName(req.CollectionName).
        Vector(req.Vector).
        TopK(int(req.TopK)).
        Build()

    return s.proxy.fsm.vectorClient.Search(ctx, searchReq)
}
```

## Go Client Cluster Support

### 1. Cluster-Aware Client

Location: `/home/akash/Dev/vector-db-rs/vector_xlite_go_client/cluster/`

```go
// cluster/client.go
package cluster

import (
    "context"
    "sync"
    "time"
)

// ClusterClient provides cluster-aware operations
type ClusterClient struct {
    nodes       map[string]*NodeConnection
    leaderID    string
    leaderConn  *grpc.ClientConn
    mu          sync.RWMutex
    config      *ClusterClientConfig
}

type ClusterClientConfig struct {
    InitialNodes     []string      // Initial node addresses
    RefreshInterval  time.Duration // How often to refresh cluster state
    RetryAttempts    int           // Number of retry attempts
    RetryDelay       time.Duration // Delay between retries
    ReadConsistency  ReadConsistency
}

type ReadConsistency int

const (
    ReadLocal          ReadConsistency = iota // Read from any node
    ReadLeader                                // Always read from leader
    ReadLeaderVerified                        // Read from leader with verify
)

// NewClusterClient creates a cluster-aware client
func NewClusterClient(ctx context.Context, config *ClusterClientConfig) (*ClusterClient, error) {
    cc := &ClusterClient{
        nodes:  make(map[string]*NodeConnection),
        config: config,
    }

    // Connect to initial nodes
    for _, addr := range config.InitialNodes {
        if err := cc.addNode(ctx, addr); err != nil {
            continue // Try next node
        }
    }

    // Discover leader
    if err := cc.refreshClusterState(ctx); err != nil {
        return nil, err
    }

    // Start background refresh
    go cc.backgroundRefresh(ctx)

    return cc, nil
}

// refreshClusterState discovers current leader and cluster topology
func (cc *ClusterClient) refreshClusterState(ctx context.Context) error {
    cc.mu.Lock()
    defer cc.mu.Unlock()

    for _, node := range cc.nodes {
        info, err := node.client.GetClusterInfo(ctx, &pb.GetClusterInfoRequest{})
        if err != nil {
            continue
        }

        cc.leaderID = info.LeaderId

        // Update node list
        for _, n := range info.Nodes {
            if _, exists := cc.nodes[n.NodeId]; !exists {
                cc.addNodeLocked(ctx, n.Addr)
            }
        }

        return nil
    }

    return ErrNoAvailableNodes
}
```

### 2. Automatic Failover and Retry

```go
// cluster/operations.go
package cluster

func (cc *ClusterClient) Insert(ctx context.Context, req *InsertRequest) error {
    return cc.withRetry(ctx, func(conn *grpc.ClientConn) error {
        client := pb.NewClusterServiceClient(conn)
        _, err := client.Insert(ctx, req.ToPB())
        return err
    })
}

func (cc *ClusterClient) withRetry(ctx context.Context, op func(*grpc.ClientConn) error) error {
    var lastErr error

    for attempt := 0; attempt < cc.config.RetryAttempts; attempt++ {
        conn := cc.getLeaderConn()
        if conn == nil {
            if err := cc.refreshClusterState(ctx); err != nil {
                lastErr = err
                time.Sleep(cc.config.RetryDelay)
                continue
            }
            conn = cc.getLeaderConn()
        }

        err := op(conn)
        if err == nil {
            return nil
        }

        lastErr = err

        // Check if error indicates leader change
        if isLeadershipError(err) {
            cc.clearLeader()
            cc.refreshClusterState(ctx)
            continue
        }

        // Check if error is retryable
        if !isRetryable(err) {
            return err
        }

        time.Sleep(cc.config.RetryDelay)
    }

    return fmt.Errorf("operation failed after %d attempts: %w", cc.config.RetryAttempts, lastErr)
}

func isLeadershipError(err error) bool {
    s, ok := status.FromError(err)
    if !ok {
        return false
    }

    code := s.Code()
    msg := s.Message()

    return code == codes.FailedPrecondition &&
           (strings.Contains(msg, "not leader") ||
            strings.Contains(msg, "leadership lost"))
}
```

### 3. Leader Discovery

```go
// cluster/discovery.go
package cluster

// DiscoverLeader finds the current cluster leader
func (cc *ClusterClient) DiscoverLeader(ctx context.Context) (string, error) {
    cc.mu.RLock()
    nodes := make([]*NodeConnection, 0, len(cc.nodes))
    for _, n := range cc.nodes {
        nodes = append(nodes, n)
    }
    cc.mu.RUnlock()

    for _, node := range nodes {
        info, err := node.client.GetClusterInfo(ctx, &pb.GetClusterInfoRequest{})
        if err != nil {
            continue
        }

        if info.LeaderAddr != "" {
            cc.mu.Lock()
            cc.leaderID = info.LeaderId
            cc.mu.Unlock()
            return info.LeaderAddr, nil
        }
    }

    return "", ErrNoLeaderFound
}

// WatchLeadership monitors leadership changes
func (cc *ClusterClient) WatchLeadership(ctx context.Context) <-chan LeadershipEvent {
    ch := make(chan LeadershipEvent, 10)

    go func() {
        defer close(ch)
        ticker := time.NewTicker(1 * time.Second)
        defer ticker.Stop()

        var lastLeader string
        for {
            select {
            case <-ctx.Done():
                return
            case <-ticker.C:
                leader, _ := cc.DiscoverLeader(ctx)
                if leader != lastLeader {
                    ch <- LeadershipEvent{
                        OldLeader: lastLeader,
                        NewLeader: leader,
                        Timestamp: time.Now(),
                    }
                    lastLeader = leader
                }
            }
        }
    }()

    return ch
}
```

## Testing Strategy

### 1. Unit Tests

Location: `/home/akash/Dev/vector_xlite_raft/proxy/`

```go
// proxy/fsm_test.go
package proxy

func TestFSM_Apply_Insert(t *testing.T) {
    // Mock VectorXLite client
    mockClient := &MockVectorClient{}
    mockClient.On("Insert", mock.Anything, mock.Anything).Return(nil)

    fsm := &VectorXLiteFSM{vectorClient: mockClient}

    payload, _ := json.Marshal(&InsertPayload{
        CollectionName: "test",
        ID:             1,
        Vector:         []float32{1.0, 2.0, 3.0},
    })
    cmd, _ := json.Marshal(&Command{Type: CmdInsert, Payload: payload})

    result := fsm.Apply(&raft.Log{Data: cmd})

    assert.Nil(t, result.(*ApplyResult).Error)
    mockClient.AssertExpectations(t)
}

func TestFSM_Snapshot(t *testing.T) {
    mockClient := &MockVectorClient{}
    expectedCollector := &types.SnapshotCollector{
        Chunks: []types.SnapshotChunk{{Sequence: 1, IsFinal: true}},
    }
    mockClient.On("ExportSnapshotSync", mock.Anything, mock.Anything).Return(expectedCollector, nil)

    fsm := &VectorXLiteFSM{vectorClient: mockClient}

    snapshot, err := fsm.Snapshot()

    assert.NoError(t, err)
    assert.NotNil(t, snapshot)
}

func TestFSM_Restore(t *testing.T) {
    mockClient := &MockVectorClient{}
    mockClient.On("ImportSnapshot", mock.Anything, mock.Anything).Return(&types.ImportSnapshotResponse{Success: true}, nil)

    fsm := &VectorXLiteFSM{vectorClient: mockClient}

    // Create snapshot data
    snapshotData := createTestSnapshotData()
    reader := io.NopCloser(bytes.NewReader(snapshotData))

    err := fsm.Restore(reader)

    assert.NoError(t, err)
    mockClient.AssertExpectations(t)
}
```

### 2. Integration Tests

Location: `/home/akash/Dev/vector_xlite_raft/integration/`

```go
// integration/cluster_test.go
package integration

func TestCluster_ThreeNode_LeaderElection(t *testing.T) {
    cluster := NewTestCluster(t, 3)
    defer cluster.Shutdown()

    // Wait for leader election
    leader := cluster.WaitForLeader(10 * time.Second)
    require.NotNil(t, leader)

    // Verify all nodes agree on leader
    for _, node := range cluster.Nodes {
        leaderAddr, _ := node.Raft.LeaderWithID()
        assert.Equal(t, leader.Config.RaftAddr, string(leaderAddr))
    }
}

func TestCluster_WriteReplication(t *testing.T) {
    cluster := NewTestCluster(t, 3)
    defer cluster.Shutdown()

    leader := cluster.WaitForLeader(10 * time.Second)

    // Create collection through leader
    err := leader.CreateCollection("test_collection", 4, "cosine")
    require.NoError(t, err)

    // Insert vector
    err = leader.Insert("test_collection", 1, []float32{1.0, 2.0, 3.0, 4.0})
    require.NoError(t, err)

    // Wait for replication
    time.Sleep(100 * time.Millisecond)

    // Verify data on all nodes
    for _, node := range cluster.Nodes {
        results, err := node.Search("test_collection", []float32{1.0, 2.0, 3.0, 4.0}, 1)
        require.NoError(t, err)
        assert.Len(t, results, 1)
        assert.Equal(t, int64(1), results[0].Rowid)
    }
}

func TestCluster_SnapshotAndRestore(t *testing.T) {
    cluster := NewTestCluster(t, 3)
    defer cluster.Shutdown()

    leader := cluster.WaitForLeader(10 * time.Second)

    // Insert many vectors to trigger snapshot
    for i := 0; i < 1000; i++ {
        vec := generateRandomVector(128)
        err := leader.Insert("vectors", int64(i), vec)
        require.NoError(t, err)
    }

    // Force snapshot
    future := leader.Raft.Snapshot()
    require.NoError(t, future.Error())

    // Add new node
    newNode := cluster.AddNode()

    // Wait for new node to catch up via snapshot
    time.Sleep(5 * time.Second)

    // Verify new node has all data
    results, err := newNode.Search("vectors", generateRandomVector(128), 10)
    require.NoError(t, err)
    assert.NotEmpty(t, results)
}
```

### 3. Failover Tests

```go
// integration/failover_test.go
package integration

func TestFailover_LeaderFailure(t *testing.T) {
    cluster := NewTestCluster(t, 3)
    defer cluster.Shutdown()

    leader := cluster.WaitForLeader(10 * time.Second)

    // Insert some data
    err := leader.Insert("test", 1, []float32{1.0, 2.0, 3.0, 4.0})
    require.NoError(t, err)

    // Kill the leader
    oldLeaderID := leader.Config.NodeID
    cluster.KillNode(oldLeaderID)

    // Wait for new leader election
    newLeader := cluster.WaitForLeader(15 * time.Second)
    require.NotNil(t, newLeader)
    require.NotEqual(t, oldLeaderID, newLeader.Config.NodeID)

    // Verify data is still accessible
    results, err := newLeader.Search("test", []float32{1.0, 2.0, 3.0, 4.0}, 1)
    require.NoError(t, err)
    assert.Len(t, results, 1)

    // Verify writes work on new leader
    err = newLeader.Insert("test", 2, []float32{5.0, 6.0, 7.0, 8.0})
    require.NoError(t, err)
}

func TestFailover_NetworkPartition(t *testing.T) {
    cluster := NewTestCluster(t, 5)
    defer cluster.Shutdown()

    leader := cluster.WaitForLeader(10 * time.Second)

    // Partition leader from majority
    cluster.PartitionNode(leader.Config.NodeID)

    // Wait for new leader in majority partition
    newLeader := cluster.WaitForLeaderExcluding(leader.Config.NodeID, 15*time.Second)
    require.NotNil(t, newLeader)

    // Writes should work in majority partition
    err := newLeader.Insert("test", 1, []float32{1.0, 2.0, 3.0, 4.0})
    require.NoError(t, err)

    // Old leader should reject writes
    err = leader.Insert("test", 2, []float32{5.0, 6.0, 7.0, 8.0})
    require.Error(t, err)

    // Heal partition
    cluster.HealPartition(leader.Config.NodeID)

    // Old leader should step down and sync
    time.Sleep(5 * time.Second)

    // Verify all nodes have consistent data
    for _, node := range cluster.Nodes {
        results, err := node.Search("test", []float32{1.0, 2.0, 3.0, 4.0}, 1)
        require.NoError(t, err)
        assert.Len(t, results, 1)
    }
}

func TestFailover_ClientRetry(t *testing.T) {
    cluster := NewTestCluster(t, 3)
    defer cluster.Shutdown()

    // Create cluster client
    client, err := NewClusterClient(context.Background(), &ClusterClientConfig{
        InitialNodes:    cluster.GetNodeAddresses(),
        RetryAttempts:   5,
        RetryDelay:      500 * time.Millisecond,
        RefreshInterval: 1 * time.Second,
    })
    require.NoError(t, err)
    defer client.Close()

    leader := cluster.WaitForLeader(10 * time.Second)

    // Start writes in background
    errCh := make(chan error, 100)
    go func() {
        for i := 0; i < 100; i++ {
            err := client.Insert(context.Background(), &InsertRequest{
                CollectionName: "test",
                ID:             int64(i),
                Vector:         generateRandomVector(4),
            })
            if err != nil {
                errCh <- err
            }
            time.Sleep(10 * time.Millisecond)
        }
        close(errCh)
    }()

    // Kill leader mid-operation
    time.Sleep(500 * time.Millisecond)
    cluster.KillNode(leader.Config.NodeID)

    // Collect errors
    var errors []error
    for err := range errCh {
        errors = append(errors, err)
    }

    // Should have minimal errors due to retry logic
    assert.Less(t, len(errors), 10, "Too many errors during failover")
}
```

### 4. End-to-End Tests

```go
// e2e/cluster_e2e_test.go
package e2e

func TestE2E_FullClusterLifecycle(t *testing.T) {
    if testing.Short() {
        t.Skip("Skipping e2e test in short mode")
    }

    // Start Rust VectorXLite servers
    vectorServers := startVectorXLiteServers(3)
    defer stopVectorXLiteServers(vectorServers)

    // Start Raft proxy nodes
    raftNodes := startRaftProxyNodes(3, vectorServers)
    defer stopRaftProxyNodes(raftNodes)

    // Bootstrap cluster
    err := raftNodes[0].Bootstrap()
    require.NoError(t, err)

    // Join other nodes
    for i := 1; i < 3; i++ {
        err := raftNodes[0].AddVoter(raftNodes[i].Config.NodeID, raftNodes[i].Config.RaftAddr)
        require.NoError(t, err)
    }

    // Create cluster client
    client, err := cluster.NewClusterClient(context.Background(), &cluster.ClusterClientConfig{
        InitialNodes:   getProxyAddresses(raftNodes),
        RetryAttempts:  3,
        RetryDelay:     time.Second,
    })
    require.NoError(t, err)
    defer client.Close()

    // Create collection
    err = client.CreateCollection(context.Background(), &cluster.CreateCollectionRequest{
        Name:      "products",
        Dimension: 128,
        Distance:  "cosine",
        Schema:    "CREATE TABLE products (rowid INTEGER PRIMARY KEY, name TEXT, price REAL)",
    })
    require.NoError(t, err)

    // Insert vectors
    for i := 0; i < 100; i++ {
        err = client.Insert(context.Background(), &cluster.InsertRequest{
            CollectionName:     "products",
            ID:                 int64(i),
            Vector:             generateRandomVector(128),
            PayloadInsertQuery: fmt.Sprintf("INSERT INTO products (name, price) VALUES ('Product %d', %f)", i, float64(i)*1.5),
        })
        require.NoError(t, err)
    }

    // Search
    results, err := client.Search(context.Background(), &cluster.SearchRequest{
        CollectionName: "products",
        Vector:         generateRandomVector(128),
        TopK:           10,
        PayloadQuery:   "SELECT name, price FROM products WHERE rowid = ?",
    })
    require.NoError(t, err)
    assert.Len(t, results, 10)

    // Verify cluster info
    info, err := client.GetClusterInfo(context.Background())
    require.NoError(t, err)
    assert.Len(t, info.Nodes, 3)
    assert.NotEmpty(t, info.LeaderID)
}
```

### 5. Test Utilities

```go
// testutil/cluster.go
package testutil

type TestCluster struct {
    t           *testing.T
    Nodes       []*TestNode
    VectorPorts []int
    DataDir     string
}

func NewTestCluster(t *testing.T, size int) *TestCluster {
    dataDir, _ := os.MkdirTemp("", "rafttest-*")

    cluster := &TestCluster{
        t:       t,
        DataDir: dataDir,
    }

    // Start VectorXLite servers and Raft proxies
    for i := 0; i < size; i++ {
        node := cluster.createNode(i)
        cluster.Nodes = append(cluster.Nodes, node)
    }

    // Bootstrap first node
    config := raft.Configuration{
        Servers: []raft.Server{{
            ID:       raft.ServerID(cluster.Nodes[0].Config.NodeID),
            Address:  raft.ServerAddress(cluster.Nodes[0].Config.RaftAddr),
            Suffrage: raft.Voter,
        }},
    }
    cluster.Nodes[0].Raft.BootstrapCluster(config)

    // Add other nodes
    for i := 1; i < size; i++ {
        cluster.Nodes[0].Raft.AddVoter(
            raft.ServerID(cluster.Nodes[i].Config.NodeID),
            raft.ServerAddress(cluster.Nodes[i].Config.RaftAddr),
            0, 10*time.Second,
        )
    }

    return cluster
}

func (c *TestCluster) WaitForLeader(timeout time.Duration) *TestNode {
    deadline := time.Now().Add(timeout)
    for time.Now().Before(deadline) {
        for _, node := range c.Nodes {
            if node.Raft.State() == raft.Leader {
                return node
            }
        }
        time.Sleep(100 * time.Millisecond)
    }
    return nil
}

func (c *TestCluster) KillNode(nodeID string) {
    for i, node := range c.Nodes {
        if node.Config.NodeID == nodeID {
            node.Shutdown()
            c.Nodes = append(c.Nodes[:i], c.Nodes[i+1:]...)
            return
        }
    }
}
```

## Implementation Phases

### Phase 1: Core Infrastructure (Week 1-2)
- [ ] Create Raft proxy Go module structure
- [ ] Implement FSM with basic Apply/Snapshot/Restore
- [ ] Implement command serialization
- [ ] Add unit tests for FSM

### Phase 2: Cluster API (Week 2-3)
- [ ] Define cluster protobuf schema
- [ ] Implement ClusterService gRPC server
- [ ] Add leader forwarding logic
- [ ] Implement node management (join/leave)

### Phase 3: Client SDK (Week 3-4)
- [ ] Implement cluster-aware client
- [ ] Add leader discovery
- [ ] Implement automatic failover and retry
- [ ] Add connection pooling

### Phase 4: Testing (Week 4-5)
- [ ] Unit tests for all components
- [ ] Integration tests with 3-5 node clusters
- [ ] Failover and partition tests
- [ ] End-to-end tests with Go client

### Phase 5: Documentation & Polish (Week 5-6)
- [ ] API documentation
- [ ] Deployment guide
- [ ] Performance benchmarks
- [ ] Example applications

## Configuration Example

```yaml
# config.yaml for a 3-node cluster
nodes:
  - id: node1
    raft_addr: "10.0.0.1:7000"
    client_addr: "10.0.0.1:8000"
    vector_addr: "localhost:50051"
    data_dir: "/data/raft/node1"

  - id: node2
    raft_addr: "10.0.0.2:7000"
    client_addr: "10.0.0.2:8000"
    vector_addr: "localhost:50051"
    data_dir: "/data/raft/node2"

  - id: node3
    raft_addr: "10.0.0.3:7000"
    client_addr: "10.0.0.3:8000"
    vector_addr: "localhost:50051"
    data_dir: "/data/raft/node3"

raft:
  heartbeat_timeout: "1s"
  election_timeout: "1s"
  snapshot_interval: "120s"
  snapshot_threshold: 8192

client:
  retry_attempts: 3
  retry_delay: "500ms"
  read_consistency: "local"  # or "leader"
```

## Key Design Decisions

1. **Sidecar Architecture**: Go Raft proxy runs alongside each Rust VectorXLite instance, communicating via gRPC. This avoids FFI complexity while leveraging HashiCorp Raft's maturity.

2. **Command-Based Replication**: All write operations are serialized as JSON commands and replicated through Raft logs. This allows deterministic replay on all nodes.

3. **Snapshot Integration**: FSM snapshots use the existing VectorXLite snapshot API, ensuring consistency between Raft state and database state.

4. **Read Flexibility**: Clients can choose between local reads (lower latency, eventual consistency) or leader reads (strong consistency).

5. **Transparent Failover**: The cluster client automatically discovers and follows the leader, retrying operations across leader elections.
