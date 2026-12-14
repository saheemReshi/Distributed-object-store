package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRaftStartupRejectsInvalidConfigAndDoesNotCreateSQLite(t *testing.T) {
	t.Setenv("METADATA_BACKEND", "raft")
	t.Setenv("RAFT_PEERS", "missing-address")
	path := filepath.Join(t.TempDir(), "unused.db")
	t.Setenv("METADATA_DB_PATH", path)
	if _, _, err := openStore(false); err == nil || !strings.Contains(err.Error(), "RAFT_PEERS") {
		t.Fatalf("expected explicit Raft configuration error, got %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("Raft startup unexpectedly created SQLite: %v", err)
	}
}

func TestRaftStartupRejectsPhysicalGarbageCollection(t *testing.T) {
	request := filepath.Join(t.TempDir(), "gc.request")
	if err := os.WriteFile(request, []byte(`{"mode":"delete"}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("METADATA_BACKEND", "raft")
	t.Setenv("GC_REQUEST_PATH", request)
	if _, err := prepareStartupGC(); err == nil || !strings.Contains(err.Error(), "requires the SQLite backend") {
		t.Fatalf("expected SQLite-only GC error, got %v", err)
	}
	if _, err := os.Stat(request); err != nil {
		t.Fatal(err)
	}
}
