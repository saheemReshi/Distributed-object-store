package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/hashicorp/raft"
)

// Object hides the tombstone from HTTP JSON. The durable encoding keeps it.
type raftObject struct {
	Object   Object `json:"object"`
	Deleting bool   `json:"deleting"`
}

type raftCommand struct {
	Operation   string            `json:"operation"`
	Object      *raftObject       `json:"object,omitempty"`
	ID          string            `json:"id,omitempty"`
	ChunkID     string            `json:"chunk_id,omitempty"`
	Patch       map[string]string `json:"patch,omitempty"`
	ModifiedAt  *time.Time        `json:"modified_at,omitempty"`
	Expected    []string          `json:"expected,omitempty"`
	Replacement []string          `json:"replacement,omitempty"`
}

type raftResult struct {
	object Object
	err    error
}

type raftFSM struct{ store *MemoryStore }

func (f *raftFSM) Apply(entry *raft.Log) any {
	var command raftCommand
	if err := json.Unmarshal(entry.Data, &command); err != nil {
		return raftResult{err: fmt.Errorf("decode Raft command: %w", err)}
	}
	ctx := context.Background()
	name := command.ID
	var result raftResult
	switch command.Operation {
	case "create":
		if command.Object == nil {
			return raftResult{err: errors.New("missing object in Raft create command")}
		}
		obj := command.Object.Object
		obj.Deleting = command.Object.Deleting
		result.err = f.store.CreateObject(ctx, obj)
	case "patch":
		if command.ModifiedAt == nil || command.ModifiedAt.IsZero() {
			return raftResult{err: errors.New("missing timestamp in Raft patch command")}
		}
		result.object, result.err = f.store.patchCustomMetadataAt(ctx, name, command.Patch, *command.ModifiedAt)
	case "mark-deleting":
		result.err = f.store.MarkDeleting(ctx, name)
	case "delete":
		result.err = f.store.DeleteObject(ctx, name)
	case "update-replicas":
		result.err = f.store.UpdateChunkReplicas(ctx, name, command.ChunkID, command.Expected, command.Replacement)
	default:
		result.err = fmt.Errorf("unknown Raft command %q", command.Operation)
	}
	return result
}

type raftSnapshot struct {
	Version int          `json:"version"`
	Objects []raftObject `json:"objects"`
}

func (f *raftFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	snapshot := &raftSnapshot{Version: 1, Objects: make([]raftObject, 0, len(f.store.objects))}
	for _, obj := range f.store.objects {
		snapshot.Objects = append(snapshot.Objects, raftObject{cloneObject(obj), obj.Deleting})
	}
	sort.Slice(snapshot.Objects, func(i, j int) bool { return snapshot.Objects[i].Object.ID < snapshot.Objects[j].Object.ID })
	return snapshot, nil
}

func (s *raftSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s); err != nil {
		return errors.Join(err, sink.Cancel())
	}
	return sink.Close()
}

func (*raftSnapshot) Release() {}

func (f *raftFSM) Restore(reader io.ReadCloser) error {
	defer reader.Close()
	decoder := json.NewDecoder(reader)
	var snapshot raftSnapshot
	if err := decoder.Decode(&snapshot); err != nil {
		return fmt.Errorf("decode Raft snapshot: %w", err)
	}
	if snapshot.Version != 1 {
		return fmt.Errorf("unsupported Raft snapshot version %d", snapshot.Version)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("unexpected data after Raft snapshot")
	}
	objects := make(map[string]Object, len(snapshot.Objects))
	for _, record := range snapshot.Objects {
		obj := record.Object
		if _, exists := objects[obj.ID]; exists {
			return fmt.Errorf("duplicate object %q in Raft snapshot", obj.ID)
		}
		obj.Deleting = record.Deleting
		objects[obj.ID] = obj
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.objects = objects
	return nil
}
