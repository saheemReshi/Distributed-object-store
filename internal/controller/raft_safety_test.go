package controller

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mini-object-store/internal/metadata"
)

// Simulate a lost reply after metadata is durably committed.
type uncertainCreate struct{ metadata.Store }

func (s uncertainCreate) CreateObject(ctx context.Context, obj metadata.Object) error {
	if err := s.Store.CreateObject(ctx, obj); err != nil {
		return err
	}
	return metadata.ErrRaftUnavailable
}

func TestReplicatedUploadKeepsChunksOnUncertainCommit(t *testing.T) {
	c := newTestCluster(t)
	ctx := context.Background()
	store := c.service.store
	c.service.store = uncertainCreate{store}
	c.service.preserveWorkerData = true
	payload := []byte("metadata committed before leadership was lost")
	if _, err := c.service.Upload(ctx, "uncertain", "", nil, bytes.NewReader(payload)); !errors.Is(err, metadata.ErrRaftUnavailable) {
		t.Fatalf("expected uncertain outcome: %v", err)
	}
	objects, err := store.ListObjects(ctx)
	if err != nil || len(objects) != 1 {
		t.Fatalf("expected committed manifest: %+v %v", objects, err)
	}
	c.checkDownload(t, objects[0], payload)
	if len(c.service.pendingCleanup) != 0 {
		t.Fatal("an uncertain operation entered the cleanup queue")
	}
	if err := c.service.DeleteObject(ctx, objects[0].ID); err != nil {
		t.Fatal(err)
	}
	obj, err := store.GetObject(ctx, objects[0].ID)
	if err != nil || !obj.Deleting {
		t.Fatalf("logical deletion did not retain a tombstone: %+v %v", obj, err)
	}
	for _, id := range obj.Chunks[0].Replicas {
		if _, err := os.Stat(filepath.Join(c.workers[id].dir, obj.Chunks[0].ID)); err != nil {
			t.Fatalf("logical deletion removed worker data: %v", err)
		}
	}
}

func TestReplicatedRepairRestoresPlacementWithoutDeletingAnyWorkerFile(t *testing.T) {
	c := newTestCluster(t)
	c.service.preserveWorkerData = true
	ctx := context.Background()
	data := []byte("verified surviving replica")
	obj := c.upload(t, data)
	chunk := obj.Chunks[0]
	victim := chunk.Replicas[0]
	corrupt := []byte("wrong bytes")
	stale := filepath.Join(c.workers[victim].dir, chunk.ID)
	if err := os.WriteFile(stale, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.service.RepairOnce(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := c.service.store.GetObject(ctx, obj.ID)
	if err != nil {
		t.Fatal(err)
	}
	if replicas := current.Chunks[0].Replicas; len(replicas) != 2 || replicas[0] == replicas[1] || containsWorker(replicas, victim) {
		t.Fatalf("expected two distinct valid placements: %v", replicas)
	}
	for _, id := range current.Chunks[0].Replicas {
		got, err := os.ReadFile(filepath.Join(c.workers[id].dir, chunk.ID))
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("invalid repaired copy on %s: %q %v", id, got, err)
		}
	}
	got, err := os.ReadFile(stale)
	if err != nil || !bytes.Equal(got, corrupt) {
		t.Fatalf("repair touched stale copy: %q %v", got, err)
	}
	c.checkDownload(t, current, data)
}
