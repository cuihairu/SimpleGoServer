package reactor

import (
	"context"
	"net"
	"runtime"
	"testing"
	"time"
)

// TestNewWorkerGroupWorkerCount pins the worker-count rule at the place it
// is consumed: NewWorkerGroup must resolve the count through
// GetNumWorkers, not carry its own copy of the rule that can drift.
func TestNewWorkerGroupWorkerCount(t *testing.T) {
	cases := []struct {
		name string
		set  func(o *ServerOptions)
		want int
	}{
		{"zero means one per cpu", func(o *ServerOptions) { o.Multicore = false; o.NumWorkers = 0 }, runtime.NumCPU()},
		{"overshoot clamps to cpu count", func(o *ServerOptions) { o.Multicore = false; o.NumWorkers = 999 }, runtime.NumCPU()},
		{"multicore forces one per cpu", func(o *ServerOptions) { o.Multicore = true; o.NumWorkers = 1 }, runtime.NumCPU()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := NewServerOptions()
			tc.set(opts)
			group, err := NewWorkerGroup(opts, context.Background(), nopEventListener{}, nil, nil)
			if err != nil {
				t.Fatalf("NewWorkerGroup(): %v", err)
			}
			count := 0
			group.balancer.Iterate(func(*Worker) bool {
				count++
				return true
			})
			if count != tc.want {
				t.Fatalf("worker count = %d, want %d", count, tc.want)
			}
		})
	}
}

// TestNewReactorResolvesEmptyListenerThroughGetListener pins the wiring:
// NewReactor must resolve the listener through GetListener so the empty
// fallback reaches the default address, instead of reading the raw field.
func TestNewReactorResolvesEmptyListenerThroughGetListener(t *testing.T) {
	// the fallback binds 127.0.0.1:8080; skip when another process owns it
	l, err := net.Listen("tcp", "127.0.0.1:8080")
	if err != nil {
		t.Skip("port 8080 is busy; skipping the default-listener resolution test")
	}
	_ = l.Close()

	opts := NewServerOptions()
	opts.Listener = ""
	reactor, err := NewReactor(opts, nil, nopEventListener{}, nil, nil)
	if err != nil {
		t.Fatalf("an empty Listener must resolve to the default through GetListener: %v", err)
	}
	t.Cleanup(func() { _ = reactor.ShutdownWithTimeout(time.Second) })
	if got := reactor.Addr().String(); got != "127.0.0.1:8080" {
		t.Fatalf("reactor bound %s, want 127.0.0.1:8080", got)
	}
}
