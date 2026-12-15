package worker

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"
)

const (
	heartbeatInterval = 2 * time.Second
	retryInterval     = 2 * time.Second
	requestTimeout    = 3 * time.Second
)

// RunMembership registers, sends heartbeats, and retries until ctx is canceled.
// A controller restart loses its registry; an unknown-worker heartbeat response
// sends this loop back through registration without restarting the worker.
func RunMembership(
	ctx context.Context,
	client *http.Client,
	controllerURL string,
	workerID string,
	advertiseURL string,
) {
	RunMembershipURLs(ctx, client, []string{controllerURL}, workerID, advertiseURL)
}

// RunMembershipURLs probes the configured controllers and rotates away from a
// leader that refuses heartbeats or is unreachable. There are no HTTP redirects.
func RunMembershipURLs(ctx context.Context, client *http.Client, urls []string, workerID, advertiseURL string) {
	if len(urls) == 0 {
		return
	}
	index := 0
	for ctx.Err() == nil {
		registered := false
		for range urls {
			reqCtx, cancel := context.WithTimeout(ctx, requestTimeout)
			err := Register(reqCtx, client, urls[index], workerID, advertiseURL)
			cancel()
			if err == nil {
				registered = true
				log.Printf("worker %s registered with %s", workerID, urls[index])
				break
			}
			log.Printf("registration failed: %v", err)
			index = (index + 1) % len(urls)
			if ctx.Err() != nil {
				return
			}
		}
		if !registered {
			if !waitOrDone(ctx, retryInterval) {
				return
			}
			continue
		}

		for ctx.Err() == nil {
			reqCtx, cancel := context.WithTimeout(ctx, requestTimeout)
			err := Heartbeat(reqCtx, client, urls[index], workerID)
			cancel()
			if errors.Is(err, ErrNotRegistered) {
				break // The current controller may have restarted.
			}
			if err != nil {
				log.Printf("heartbeat failed: %v", err)
				if len(urls) > 1 {
					index = (index + 1) % len(urls)
					break
				}
			}
			if !waitOrDone(ctx, heartbeatInterval) {
				return
			}
		}
	}
}

func waitOrDone(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false

	case <-timer.C:
		return true
	}
}
