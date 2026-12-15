package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	boltlib "go.etcd.io/bbolt"
)

const raftOperationTimeout = 5 * time.Second

// ErrRaftUnavailable includes errors with uncertain write outcomes. The object
// service must never reclaim worker data on the basis of these errors.
var ErrRaftUnavailable = errors.New("Raft leader or quorum unavailable")

type RaftPeer struct {
	ID      string
	Address string
}

type RaftConfig struct {
	ID        string
	Bind      string
	Advertise string
	DataDir   string
	Peers     []RaftPeer
	Bootstrap bool
}

type RaftStore struct {
	node      *raft.Raft
	transport *raft.NetworkTransport
	bolt      *raftboltdb.BoltStore
	memory    *MemoryStore
	id        string
}

var _ Store = (*RaftStore)(nil)

func OpenRaftStore(cfg RaftConfig) (*RaftStore, error) {
	if cfg.ID == "" || cfg.Bind == "" || cfg.Advertise == "" || cfg.DataDir == "" || len(cfg.Peers) != 3 {
		return nil, errors.New("Raft needs a local ID, bind and advertised addresses, a data directory, and exactly three peers")
	}
	cluster := raft.Configuration{}
	ids, addresses := map[string]bool{}, map[string]bool{}
	for _, peer := range cfg.Peers {
		host, port, err := net.SplitHostPort(peer.Address)
		if peer.ID == "" || host == "" || port == "" || err != nil || ids[peer.ID] || addresses[peer.Address] {
			return nil, fmt.Errorf("invalid or duplicate Raft peer %q at %q", peer.ID, peer.Address)
		}
		if peer.ID == cfg.ID && peer.Address != cfg.Advertise {
			return nil, errors.New("local Raft peer address must match the advertised address")
		}
		ids[peer.ID], addresses[peer.Address] = true, true
		cluster.Servers = append(cluster.Servers, raft.Server{ID: raft.ServerID(peer.ID), Address: raft.ServerAddress(peer.Address), Suffrage: raft.Voter})
	}
	if !ids[cfg.ID] {
		return nil, errors.New("local Raft node must appear in the peer list")
	}
	advertise, err := net.ResolveTCPAddr("tcp", cfg.Advertise)
	if err != nil {
		return nil, fmt.Errorf("resolve Raft advertised address: %w", err)
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	bolt, err := raftboltdb.New(raftboltdb.Options{Path: filepath.Join(cfg.DataDir, "raft.db"), BoltOptions: &boltlib.Options{Timeout: raftOperationTimeout}})
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransport(cfg.Bind, advertise, 3, 2*time.Second, os.Stderr)
	if err != nil {
		bolt.Close()
		return nil, err
	}

	snapshots, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
	if err != nil {
		return nil, errors.Join(err, transport.Close(), bolt.Close())
	}
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.LogLevel = "WARN"
	existing, err := raft.HasExistingState(bolt, bolt, snapshots)
	if err != nil {
		return nil, errors.Join(err, transport.Close(), bolt.Close())
	}
	if cfg.Bootstrap && !existing {
		if err := raft.BootstrapCluster(rc, bolt, bolt, snapshots, transport, cluster); err != nil {
			return nil, errors.Join(err, transport.Close(), bolt.Close())
		}
	}

	memory := NewMemoryStore()
	node, err := raft.NewRaft(rc, &raftFSM{store: memory}, bolt, bolt, snapshots, transport)
	if err != nil {
		return nil, errors.Join(err, transport.Close(), bolt.Close())
	}
	return &RaftStore{node: node, transport: transport, bolt: bolt, memory: memory, id: cfg.ID}, nil
}

func (s *RaftStore) Close() error {
	return errors.Join(s.node.Shutdown().Error(), s.transport.Close(), s.bolt.Close())
}

func (s *RaftStore) NodeID() string { return s.id }

func (s *RaftStore) Leadership() (leader string, term uint64, localLeader bool) {
	_, id := s.node.LeaderWithID()
	return string(id), s.node.CurrentTerm(), s.node.State() == raft.Leader
}

func (s *RaftStore) LeaderChanges() <-chan bool { return s.node.LeaderCh() }

// ConfirmLeader contacts a quorum, so an isolated former leader cannot serve
// local metadata while it still considers itself leader.
func (s *RaftStore) ConfirmLeader(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.node.State() != raft.Leader {
		return ErrRaftUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, raftOperationTimeout)
	defer cancel()
	return waitRaft(ctx, s.node.VerifyLeader())
}

func waitRaft(ctx context.Context, future raft.Future) error {
	// The library completes admitted futures on apply, stepdown, or shutdown.
	// The caller can time out first without treating the command as rejected.
	done := make(chan error, 1)
	go func() { done <- future.Error() }()
	select {
	case err := <-done:
		if err != nil {
			return errors.Join(ErrRaftUnavailable, err)
		}
		return nil
	case <-ctx.Done():
		return errors.Join(ErrRaftUnavailable, ctx.Err())
	}
}

func (s *RaftStore) apply(ctx context.Context, command raftCommand) (Object, error) {
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, raftOperationTimeout)
	defer cancel()
	data, err := json.Marshal(command)
	if err != nil {
		return Object{}, err
	}
	deadline, _ := ctx.Deadline()
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return Object{}, context.DeadlineExceeded
	}
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	future := s.node.Apply(data, timeout)
	if err := waitRaft(ctx, future); err != nil {
		return Object{}, err
	}
	result := future.Response().(raftResult)
	return result.object, result.err
}

func (s *RaftStore) readBarrier(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, raftOperationTimeout)
	defer cancel()
	if err := s.ConfirmLeader(ctx); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return context.DeadlineExceeded
	}
	return waitRaft(ctx, s.node.Barrier(timeout))
}

func (s *RaftStore) CreateObject(ctx context.Context, obj Object) error {
	_, err := s.apply(ctx, raftCommand{Operation: "create", Object: &raftObject{obj, obj.Deleting}})
	return err
}

func (s *RaftStore) GetObject(ctx context.Context, id string) (Object, error) {
	if err := s.readBarrier(ctx); err != nil {
		return Object{}, err
	}
	return s.memory.GetObject(ctx, id)
}

func (s *RaftStore) ListObjects(ctx context.Context) ([]Object, error) {
	if err := s.readBarrier(ctx); err != nil {
		return nil, err
	}
	return s.memory.ListObjects(ctx)
}

func (s *RaftStore) PatchCustomMetadata(ctx context.Context, id string, patch map[string]string) (Object, error) {
	now := time.Now().UTC()
	return s.apply(ctx, raftCommand{Operation: "patch", ID: id, Patch: patch, ModifiedAt: &now})
}

func (s *RaftStore) MarkDeleting(ctx context.Context, id string) error {
	_, err := s.apply(ctx, raftCommand{Operation: "mark-deleting", ID: id})
	return err
}

func (s *RaftStore) DeleteObject(ctx context.Context, id string) error {
	_, err := s.apply(ctx, raftCommand{Operation: "delete", ID: id})
	return err
}

func (s *RaftStore) UpdateChunkReplicas(ctx context.Context, objectID, chunkID string, expected, replacement []string) error {
	_, err := s.apply(ctx, raftCommand{Operation: "update-replicas", ID: objectID, ChunkID: chunkID, Expected: expected, Replacement: replacement})
	return err
}
