package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"mini-object-store/internal/metadata"
)

func TestRaftCompose(t *testing.T) {
	if os.Getenv("OBJECTSTORE_RAFT_E2E") != "1" {
		t.Skip("set OBJECTSTORE_RAFT_E2E=1 to run the three-controller Docker test")
	}
	s := newRaftStack(t)
	names := []string{"controller1", "controller2", "controller3"}
	s.must("up", "--build", "--wait", "--wait-timeout", "90", "-d")
	leader := s.waitLeader()
	s.waitWorkers(leader)
	for _, peer := range names {
		if peer == leader {
			continue
		}
		status, header, _, err := s.request(peer, "GET", "/api/v1/objects", "", nil)
		if err != nil || status != 503 || header.Get("X-Objectstore-Leader-ID") != leader {
			t.Fatalf("follower did not return 503 and leader hint: %d %v %v", status, header, err)
		}
	}
	t.Log("three controllers elected one quorum-backed leader; followers supplied leader hints")

	want := make([]byte, 2_345_679)
	if _, err := rand.Read(want); err != nil {
		t.Fatal(err)
	}
	first := s.mustUpload(leader, "initial.bin", want)
	if status, _, _, err := s.patch(leader, first.ID, "persisted", "yes"); err != nil || status != 200 {
		t.Fatalf("metadata patch: %d %v", status, err)
	}

	old := leader
	s.must("kill", "-s", "SIGKILL", old)
	leader = s.waitLeader()
	if leader == old {
		t.Fatal("stopped controller still appeared as leader")
	}
	s.waitWorkers(leader)
	s.verifyObject(leader, first.ID, want)
	meta := s.metadata(leader, first.ID)
	if meta.CustomMetadata["persisted"] != "yes" || !meta.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("leader election lost acknowledged metadata: %+v", meta)
	}
	second := s.mustUpload(leader, "after-election.bin", want)
	t.Log("new leader served the old object and accepted a new upload")

	s.must("start", old)
	s.waitFollower(old, leader)
	s.must("stop", leader)
	leader = s.waitLeader()
	s.waitWorkers(leader)
	s.verifyObject(leader, second.ID, want)
	s.must(append([]string{"start"}, names...)...)
	t.Log("restarted controller rejoined and two-controller quorum could still read new metadata")

	followers := []string{}
	for _, name := range names {
		if name != leader {
			followers = append(followers, name)
		}
	}
	s.must(append([]string{"stop"}, followers...)...)
	status, _, _, err := s.patch(leader, first.ID, "minority", "no")
	if err != nil || status != 503 {
		t.Fatalf("a single controller must reject a write with 503, got %d %v", status, err)
	}
	s.must(append([]string{"start"}, followers...)...)
	leader = s.waitLeader()
	if got := s.metadata(leader, first.ID).CustomMetadata["minority"]; got != "" {
		t.Fatalf("minority write was committed: %q", got)
	}
	t.Log("loss of two controllers rejected writes without changing committed state")

	s.must("down")
	s.must("up", "--wait", "--wait-timeout", "90", "-d")
	leader = s.waitLeader()
	s.waitWorkers(leader)
	for _, id := range []string{first.ID, second.ID} {
		s.verifyObject(leader, id, want)
	}
	t.Log("complete container recreation preserved the Raft log and chunk volumes")

	old = leader
	id := strings.TrimSpace(s.must("ps", "-q", old))
	network := s.project + "_control"
	s.docker("network", "disconnect", network, id)
	leader = s.waitLeaderExcluding(old)
	s.waitWorkers(leader)
	status, _, _, err = s.patch(old, first.ID, "partition", "no")
	if err != nil || status != 503 {
		t.Fatalf("partitioned old leader must reject writes: %d %v", status, err)
	}
	third := s.mustUpload(leader, "partition-majority.bin", want)
	if got := s.metadata(leader, first.ID).CustomMetadata["partition"]; got != "" {
		t.Fatalf("isolated leader committed a write: %q", got)
	}
	s.docker("network", "connect", "--alias", old+"-raft", network, id)
	s.waitFollower(old, leader)
	t.Log("isolated old leader rejected mutations while the majority accepted uploads")

	// Prevent one of the four workers from acknowledging a chunk. Observe a
	// different worker's completed PUT before killing the controller.
	s.waitWorkers(leader)
	old = leader
	baseline := s.workerFileCount("worker1") + s.workerFileCount("worker2") + s.workerFileCount("worker3")
	s.must("pause", "worker4")
	t.Cleanup(func() { _, _ = s.compose("unpause", "worker4") })
	type uploadResult struct {
		status int
		err    error
	}
	aborted := make(chan uploadResult, 1)
	go func() {
		status, _, err := s.upload(old, "interrupted.bin", bytes.Repeat([]byte{0x5a}, 8_000_000))
		aborted <- uploadResult{status, err}
	}()
	s.wait("partial worker publication before kill", func() bool {
		return s.workerFileCount("worker1")+s.workerFileCount("worker2")+s.workerFileCount("worker3") > baseline
	})
	s.must("kill", "-s", "SIGKILL", old)
	select {
	case outcome := <-aborted:
		if outcome.err == nil && outcome.status == http.StatusCreated {
			t.Fatal("upload succeeded while one of its workers was paused")
		}
	case <-time.After(12 * time.Second):
		t.Fatal("client did not observe the interrupted upload")
	}
	s.must("unpause", "worker4")
	leader = s.waitLeaderExcluding(old)
	s.waitWorkers(leader)
	for _, obj := range []metadata.Object{first, second, third} {
		s.verifyObject(leader, obj.ID, want)
	}
	status, _, payload, err := s.request(leader, "GET", "/api/v1/objects", "", nil)
	if err != nil || status != 200 || strings.Contains(string(payload), "interrupted.bin") {
		t.Fatalf("partially uploaded object became visible: %d %s %v", status, payload, err)
	}
	t.Log("failover during physical upload preserved all acknowledged objects")

	status, _, _, err = s.request(leader, "DELETE", "/api/v1/objects/"+first.ID, "", nil)
	if err != nil || status != 204 {
		t.Fatalf("logical DELETE: %d %v", status, err)
	}
	for _, worker := range first.Chunks[0].Replicas {
		s.must("exec", "-T", worker, "test", "-f", "/data/chunks/"+first.Chunks[0].ID)
	}
	status, _, _, err = s.request(leader, "GET", "/api/v1/objects/"+first.ID, "", nil)
	if err != nil || status != 503 {
		t.Fatalf("logical DELETE did not hide object reads: %d %v", status, err)
	}
	t.Log("Raft DELETE committed a tombstone while retaining physical copies")

	// The controller interrupted above is stopped. Replace its private volume
	// and hand leadership back to the resulting quorum after it catches up.
	s.must("rm", "-f", old)
	s.docker("volume", "rm", s.project+"_"+old+"_data")
	s.must("up", "-d", "--no-deps", old)
	s.waitFollower(old, leader)
	s.must("stop", leader)
	leader = s.waitLeader()
	s.waitWorkers(leader)
	s.verifyObject(leader, third.ID, want)
	status, _, _, err = s.request(leader, "GET", "/api/v1/objects/"+first.ID, "", nil)
	if err != nil || status != 503 {
		t.Fatalf("disk replacement lost a committed tombstone: %d %v", status, err)
	}
	t.Log("a controller rebuilt after volume loss and the surviving quorum retained metadata and tombstones")

	chunk := s.metadata(leader, third.ID).Chunks[0]
	corruptWorker := chunk.Replicas[0]
	chunkPath := "/data/chunks/" + chunk.ID
	s.must("exec", "-T", corruptWorker, "sh", "-ec", "printf corrupt > \"$1\"", "sh", chunkPath)
	s.verifyObject(leader, third.ID, want)
	s.wait("leader repair publishes verified replacement", func() bool {
		replicas := s.metadata(leader, third.ID).Chunks[0].Replicas
		return len(replicas) == 2 && replicas[0] != replicas[1] && replicas[0] != corruptWorker && replicas[1] != corruptWorker
	})
	repaired := s.metadata(leader, third.ID).Chunks[0]
	for _, id := range repaired.Replicas {
		checksum := strings.Fields(s.must("exec", "-T", id, "sha256sum", chunkPath))
		if len(checksum) == 0 || checksum[0] != repaired.Checksum {
			t.Fatalf("recorded replacement on %s failed SHA-256", id)
		}
	}
	if got := strings.TrimSpace(s.must("exec", "-T", corruptWorker, "cat", chunkPath)); got != "corrupt" {
		t.Fatalf("Raft repair changed the stale physical file: %q", got)
	}
	t.Log("leader repaired a corrupted replica with a verified replacement and preserved the stale file")
}

type raftStack struct {
	t       *testing.T
	project string
	env     []string
	urls    map[string]string
	client  *http.Client
}

func newRaftStack(t *testing.T) *raftStack {
	t.Helper()
	s := &raftStack{t: t, project: fmt.Sprintf("mos-raft-e2e-%d", time.Now().UnixNano()), env: os.Environ(),
		urls: make(map[string]string), client: &http.Client{Timeout: 10 * time.Second}}
	// Hold all three OS-chosen ports at once so their values are distinct.
	var reservations []net.Listener
	for i := 1; i <= 3; i++ {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		reservations = append(reservations, listener)
		t.Cleanup(func() { listener.Close() })
		s.urls[fmt.Sprintf("controller%d", i)] = "http://" + listener.Addr().String()
		s.env = append(s.env, fmt.Sprintf("RAFT_CONTROLLER%d_PORT=%d", i, listener.Addr().(*net.TCPAddr).Port))
	}
	for _, listener := range reservations {
		listener.Close()
	}
	t.Cleanup(func() {
		s.client.CloseIdleConnections()
		if t.Failed() {
			logs, _ := s.compose("logs", "--no-color", "--tail", "35")
			t.Log(logs)
		}
		if output, err := s.compose("down", "-v", "--rmi", "all", "--remove-orphans"); err != nil {
			t.Errorf("cleanup: %v %s", err, output)
		}
	})
	return s
}

func (s *raftStack) compose(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-p", s.project, "-f", "compose.raft.yaml"}, args...)...)
	cmd.Dir, cmd.Env = "..", s.env
	output, err := cmd.CombinedOutput()
	return string(output), err
}

func (s *raftStack) must(args ...string) string {
	s.t.Helper()
	output, err := s.compose(args...)
	if err != nil {
		s.t.Fatalf("docker compose %v: %v\n%s", args, err, output)
	}
	return output
}

func (s *raftStack) docker(args ...string) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		s.t.Fatalf("docker %v: %v %s", args, err, output)
	}
}

func (s *raftStack) request(node, method, path, contentType string, body io.Reader) (int, http.Header, []byte, error) {
	req, err := http.NewRequest(method, s.urls[node]+path, body)
	if err != nil {
		return 0, nil, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := s.client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	return res.StatusCode, res.Header, data, err
}

func (s *raftStack) wait(label string, ready func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			s.t.Fatalf("timed out waiting for %s", label)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type leaderInfo struct {
	NodeID   string `json:"node_id"`
	IsLeader bool   `json:"is_leader"`
	LeaderID string `json:"leader_id"`
}

func (s *raftStack) info(node string) leaderInfo {
	status, _, body, err := s.request(node, "GET", "/internal/leader", "", nil)
	var info leaderInfo
	if err == nil && status == http.StatusOK {
		_ = json.Unmarshal(body, &info)
	}
	return info
}

func (s *raftStack) waitLeader() string {
	s.t.Helper()
	return s.waitLeaderExcluding("")
}

func (s *raftStack) waitLeaderExcluding(excluded string) string {
	s.t.Helper()
	var leader string
	s.wait("one leader with quorum", func() bool {
		leader = ""
		for node := range s.urls {
			info := s.info(node)
			if info.IsLeader {
				if leader != "" || node == excluded || info.NodeID != node || info.LeaderID != node {
					return false
				}
				leader = node
			}
		}
		return leader != ""
	})
	return leader
}

func (s *raftStack) waitFollower(node, leader string) {
	s.t.Helper()
	s.wait("follower rejoin", func() bool {
		info := s.info(node)
		return !info.IsLeader && info.LeaderID == leader
	})
}

func (s *raftStack) waitWorkers(leader string) {
	s.t.Helper()
	s.wait("four healthy workers registered at "+leader, func() bool {
		status, _, body, err := s.request(leader, "GET", "/internal/workers", "", nil)
		var registry struct {
			Workers []struct{ Status string } `json:"workers"`
		}
		if err != nil || status != 200 || json.Unmarshal(body, &registry) != nil || len(registry.Workers) != 4 {
			return false
		}
		for _, worker := range registry.Workers {
			if worker.Status != "healthy" {
				return false
			}
		}
		return true
	})
}

func (s *raftStack) upload(node, name string, content []byte) (int, metadata.Object, error) {
	var data bytes.Buffer
	form := multipart.NewWriter(&data)
	part, err := form.CreateFormFile("file", name)
	if err != nil {
		return 0, metadata.Object{}, err
	}
	if _, err := part.Write(content); err != nil {
		return 0, metadata.Object{}, err
	}
	if err := form.Close(); err != nil {
		return 0, metadata.Object{}, err
	}
	status, _, body, err := s.request(node, "POST", "/api/v1/objects", form.FormDataContentType(), &data)
	var obj metadata.Object
	if status == 201 && err == nil {
		err = json.Unmarshal(body, &obj)
	}
	return status, obj, err
}

func (s *raftStack) mustUpload(node, name string, content []byte) metadata.Object {
	s.t.Helper()
	status, obj, err := s.upload(node, name, content)
	if err != nil || status != http.StatusCreated || obj.ID == "" {
		s.t.Fatalf("upload at %s: %d %v", node, status, err)
	}
	return obj
}

func (s *raftStack) patch(node, id, key, value string) (int, http.Header, []byte, error) {
	return s.request(node, "PATCH", "/api/v1/objects/"+id+"/metadata", "application/json",
		strings.NewReader(fmt.Sprintf(`{"custom_metadata":{%q:%q}}`, key, value)))
}

func (s *raftStack) metadata(node, id string) metadata.Object {
	s.t.Helper()
	status, _, payload, err := s.request(node, "GET", "/api/v1/objects/"+id+"/metadata", "", nil)
	var obj metadata.Object
	if err != nil || status != 200 || json.Unmarshal(payload, &obj) != nil {
		s.t.Fatalf("get metadata: %d %s %v", status, payload, err)
	}
	return obj
}

func (s *raftStack) verifyObject(node, id string, want []byte) {
	s.t.Helper()
	status, _, data, err := s.request(node, "GET", "/api/v1/objects/"+id, "", nil)
	if err != nil || status != 200 || sha256.Sum256(data) != sha256.Sum256(want) {
		s.t.Fatalf("download %s through %s: status=%d bytes=%d err=%v", id, node, status, len(data), err)
	}
}

func (s *raftStack) workerFileCount(worker string) int {
	s.t.Helper()
	files := strings.Fields(s.must("exec", "-T", worker, "ls", "-1", "/data/chunks"))
	return len(files)
}
