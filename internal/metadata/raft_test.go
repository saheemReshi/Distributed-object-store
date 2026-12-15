package metadata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func TestRaftSnapshotPreservesTombstonesAndDeterministicState(t *testing.T) {
	ctx := context.Background()
	left := &raftFSM{NewMemoryStore()}
	right := &raftFSM{NewMemoryStore()}
	object := sampleObject("snapshot", 2)
	at := time.Date(2025, 1, 2, 3, 4, 5, 600, time.UTC)
	commands := []raftCommand{
		{Operation: "create", Object: &raftObject{Object: object}},
		{Operation: "patch", ID: object.ID, Patch: map[string]string{"owner": "new"}, ModifiedAt: &at},
		{Operation: "update-replicas", ID: object.ID, ChunkID: object.Chunks[0].ID, Expected: object.Chunks[0].Replicas, Replacement: []string{"w3", "w4"}},
		{Operation: "mark-deleting", ID: object.ID},
	}
	for _, command := range commands {
		data, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		for _, fsm := range []*raftFSM{left, right} {
			if result := fsm.Apply(&raft.Log{Data: data}).(raftResult); result.err != nil {
				t.Fatal(result.err)
			}
		}
	}
	object, err := left.store.GetObject(ctx, object.ID)
	if err != nil || !object.Deleting || !object.ModifiedAt.Equal(at) || object.CustomMetadata["owner"] != "new" {
		t.Fatalf("unexpected FSM state: %+v, %v", object, err)
	}
	snapshot, err := left.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var sink testSnapshotSink
	if err := snapshot.Persist(&sink); err != nil {
		t.Fatal(err)
	}
	snapshot.Release()
	if err := left.store.DeleteObject(ctx, object.ID); err != nil {
		t.Fatal(err)
	}
	restored := &raftFSM{NewMemoryStore()}
	if err := restored.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	want, _ := right.store.GetObject(ctx, object.ID)
	got, _ := restored.store.GetObject(ctx, object.ID)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot did not preserve replicated state: got %+v, want %+v", got, want)
	}
	objects, err := restored.store.ListObjects(ctx)
	if err != nil || len(objects) != 0 {
		t.Fatalf("restored tombstones became visible: %+v, %v", objects, err)
	}
}

type testSnapshotSink struct{ bytes.Buffer }

func (*testSnapshotSink) ID() string    { return "test" }
func (*testSnapshotSink) Close() error  { return nil }
func (*testSnapshotSink) Cancel() error { return nil }

func TestRaftStoreReplicatesAndPersistsAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	root := t.TempDir()
	var listeners []net.Listener
	var peers []RaftPeer
	for _, id := range []string{"r1", "r2", "r3"} {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { listener.Close() })
		listeners = append(listeners, listener)
		peers = append(peers, RaftPeer{ID: id, Address: listener.Addr().String()})
	}
	var stores [3]*RaftStore
	start := func(i int) {
		t.Helper()
		peer := peers[i]
		store, err := OpenRaftStore(RaftConfig{
			ID: peer.ID, Bind: peer.Address, Advertise: peer.Address,
			DataDir: filepath.Join(root, peer.ID), Peers: peers, Bootstrap: i == 0,
		})
		if err != nil {
			t.Fatal(err)
		}
		stores[i] = store
	}
	stop := func(i int) {
		t.Helper()
		if stores[i] != nil {
			if err := stores[i].Close(); err != nil {
				t.Error(err)
			}
			stores[i] = nil
		}
	}
	t.Cleanup(func() {
		for i := range stores {
			stop(i)
		}
	})
	for i, listener := range listeners {
		listener.Close()
		start(i)
	}

	wait := func(label string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("timed out waiting for %s", label)
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	getLeader := func() int {
		t.Helper()
		elected := -1
		wait("verified leader", func() bool {
			for i, s := range stores {
				if s != nil && s.ConfirmLeader(ctx) == nil {
					elected = i
					return true
				}
			}
			return false
		})
		return elected
	}

	leader := getLeader()
	object := sampleObject("live", 2)
	if err := stores[leader].CreateObject(ctx, object); err != nil {
		t.Fatal(err)
	}
	if err := stores[leader].CreateObject(ctx, object); !errors.Is(err, ErrObjectExists) {
		t.Fatalf("expected duplicate error, got %v", err)
	}
	patch, err := stores[leader].PatchCustomMetadata(ctx, object.ID, map[string]string{"owner": "replicated"})
	if err != nil {
		t.Fatal(err)
	}
	chunk := object.Chunks[0]
	if err := stores[leader].UpdateChunkReplicas(ctx, object.ID, chunk.ID, []string{"stale"}, []string{"w3", "w4"}); !errors.Is(err, ErrReplicaConflict) {
		t.Fatalf("CAS accepted wrong placement: %v", err)
	}
	if err := stores[leader].UpdateChunkReplicas(ctx, object.ID, chunk.ID, chunk.Replicas, []string{"w3", "w4"}); err != nil {
		t.Fatal(err)
	}
	patch.Chunks[0].Replicas = []string{"w3", "w4"}
	wait("all FSMs to agree", func() bool {
		for _, s := range stores {
			got, err := s.memory.GetObject(ctx, object.ID)
			if err != nil || !reflect.DeepEqual(got, patch) {
				return false
			}
		}
		return true
	})
	for i, s := range stores {
		if i != leader {
			if _, err := s.GetObject(ctx, object.ID); !errors.Is(err, ErrRaftUnavailable) {
				t.Fatalf("follower served a local read: %v", err)
			}
			if err := s.MarkDeleting(ctx, object.ID); !errors.Is(err, ErrRaftUnavailable) {
				t.Fatalf("follower accepted write: %v", err)
			}
		}
	}

	old := leader
	stop(old)
	leader = getLeader()
	if err := stores[leader].MarkDeleting(ctx, object.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := stores[leader].PatchCustomMetadata(ctx, object.ID, nil); !errors.Is(err, ErrObjectDeleting) {
		t.Fatalf("patch accepted tombstone: %v", err)
	}
	start(old)
	wait("restarted node to catch up", func() bool {
		got, err := stores[old].memory.GetObject(ctx, object.ID)
		return err == nil && got.Deleting
	})
	for _, s := range stores {
		if err := s.node.Snapshot().Error(); err != nil {
			t.Fatal(err)
		}
	}
	for i := range stores {
		stop(i)
	}
	for i := range stores {
		start(i)
	}
	leader = getLeader()
	got, err := stores[leader].GetObject(ctx, object.ID)
	if err != nil || !got.Deleting || !got.ModifiedAt.Equal(patch.ModifiedAt) || !reflect.DeepEqual(got.Chunks, patch.Chunks) {
		t.Fatalf("restart lost tombstone or manifest: %+v, %v", got, err)
	}
	visible, err := stores[leader].ListObjects(ctx)
	if err != nil || len(visible) != 0 {
		t.Fatalf("tombstone leaked into listing: %+v, %v", visible, err)
	}
	if err := stores[leader].DeleteObject(ctx, object.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := stores[leader].GetObject(ctx, object.ID); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("object remained after metadata DELETE: %v", err)
	}
}
