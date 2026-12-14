package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"mini-object-store/internal/controller"
	"mini-object-store/internal/metadata"
)

func openRaftStore() (*metadata.RaftStore, error) {
	cfg := metadata.RaftConfig{
		ID:        os.Getenv("RAFT_NODE_ID"),
		Bind:      os.Getenv("RAFT_BIND_ADDR"),
		Advertise: os.Getenv("RAFT_ADVERTISE_ADDR"),
		DataDir:   os.Getenv("RAFT_DATA_DIR"),
	}
	if cfg.Bind == "" {
		cfg.Bind = ":9000"
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "./data/controller/raft"
	}
	if value := os.Getenv("RAFT_BOOTSTRAP"); value != "" {
		var err error
		cfg.Bootstrap, err = strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("invalid RAFT_BOOTSTRAP: %w", err)
		}
	}
	for _, pair := range strings.Split(os.Getenv("RAFT_PEERS"), ",") {
		id, address, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok {
			return nil, errors.New("RAFT_PEERS must use comma-separated id=address pairs")
		}
		cfg.Peers = append(cfg.Peers, metadata.RaftPeer{ID: strings.TrimSpace(id), Address: strings.TrimSpace(address)})
	}
	return metadata.OpenRaftStore(cfg)
}

type leaderSession struct {
	term    uint64
	ctx     context.Context
	cancel  context.CancelFunc
	handler http.Handler
}

type raftController struct {
	ctx   context.Context
	store *metadata.RaftStore

	mu      sync.Mutex
	session *leaderSession
	repairs sync.WaitGroup
}

// Each leader term owns its registry and object locks. An old request can never
// register a worker in, or release a lock belonging to, a newer leader term.
func (c *raftController) currentSession() *leaderSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, term, leader := c.store.Leadership()
	if c.session != nil && (!leader || c.session.term != term || c.ctx.Err() != nil) {
		c.session.cancel()
		c.session = nil
	}
	if c.session == nil && leader && c.ctx.Err() == nil {
		ctx, cancel := context.WithCancel(c.ctx)
		registry := controller.NewRegistry()
		service := controller.NewObjectService(registry, c.store, controller.NewWorkerClient())
		c.session = &leaderSession{term: term, ctx: ctx, cancel: cancel, handler: controller.NewHandler(registry, service)}
		c.repairs.Go(func() { service.RunRepair(ctx, 15*time.Second) })
	}
	return c.session
}

func (c *raftController) watchLeadership() {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		c.currentSession()
		select {
		case <-c.ctx.Done():
			// Take the same mutex used by request admission before waiting.
			// After cancellation no caller can add another repair goroutine.
			c.currentSession()
			c.repairs.Wait()
			return
		case <-c.store.LeaderChanges():
		case <-ticker.C:
		}
	}
}

func (c *raftController) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/internal/leader" {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			raftJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method Not Allowed"})
			return
		}
		_, term, local := c.store.Leadership()
		quorum := local && c.store.ConfirmLeader(r.Context()) == nil
		leader, currentTerm, currentLeader := c.store.Leadership()
		isLeader := quorum && currentLeader && currentTerm == term && leader == c.store.NodeID()
		raftJSON(w, http.StatusOK, struct {
			NodeID   string `json:"node_id"`
			IsLeader bool   `json:"is_leader"`
			LeaderID string `json:"leader_id"`
			Term     uint64 `json:"term"`
		}{c.store.NodeID(), isLeader, leader, currentTerm})
		return
	}

	session := c.currentSession()
	if session == nil || c.store.ConfirmLeader(r.Context()) != nil || session != c.currentSession() {
		leader, _, _ := c.store.Leadership()
		w.Header().Set("Retry-After", "1")
		if leader != "" {
			w.Header().Set("X-Objectstore-Leader-ID", leader)
		}
		raftJSON(w, http.StatusServiceUnavailable, map[string]string{"error": metadata.ErrRaftUnavailable.Error(), "leader_id": leader})
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(session.ctx, cancel)
	defer stop()
	session.handler.ServeHTTP(w, r.WithContext(ctx))
}

func raftJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
