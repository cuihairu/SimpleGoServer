package reactor

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cuihairu/simplegoserver/pkg/handler"
)

// writingInbound answers the first read with a fixed payload through the
// pipeline, so a full handleConnection stack drives lifecycleConn.Write the
// way a real response write does.
type writingInbound struct {
	payload []byte
	wrote   atomic.Bool
}

func (w *writingInbound) HandleRead(ctx handler.InboundContext, _ handler.Message) {
	if w.wrote.Swap(true) {
		return
	}
	ctx.Write(w.payload)
}

// recordingConn is a net.Conn stub whose Write completes immediately and
// whose SetWriteDeadline calls are recorded verbatim, so tests can observe
// exactly who armed or cleared a deadline.
type recordingConn struct {
	mu     sync.Mutex
	arms   []time.Time
	writes [][]byte
}

func (c *recordingConn) Read([]byte) (int, error) { return 0, io.EOF }

func (c *recordingConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes = append(c.writes, b)
	return len(b), nil
}

func (c *recordingConn) Close() error                    { return nil }
func (c *recordingConn) LocalAddr() net.Addr             { return &net.TCPAddr{} }
func (c *recordingConn) RemoteAddr() net.Addr            { return &net.TCPAddr{} }
func (c *recordingConn) SetDeadline(time.Time) error     { return nil }
func (c *recordingConn) SetReadDeadline(time.Time) error { return nil }
func (c *recordingConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.arms = append(c.arms, t)
	return nil
}

func (c *recordingConn) deadlineCalls() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.arms...)
}

// TestLifecycleConnWriteBoundsUnguardedWrite pins the audit fix: a client
// that stops reading must not park the wrapper's Write forever. With
// writeTimeout armed the write fails with a deadline error, and the wrapper
// closes the connection so the handler goroutine's next read unblocks.
func TestLifecycleConnWriteBoundsUnguardedWrite(t *testing.T) {
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	lc := &lifecycleConn{Conn: c1, writeTimeout: 120 * time.Millisecond}

	done := make(chan error, 1)
	go func() {
		_, err := lc.Write(make([]byte, 4096))
		done <- err
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the write outlived its bound; the wedged-client hang is back")
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("write err = %v, want a deadline exceeded", err)
	}
	if !lc.closed.Load() {
		t.Fatal("a failed write must close the connection so the next read unblocks")
	}
}

// TestLifecycleConnWriteRespectsCallerDeadline pins the two-way handshake:
// a caller that armed its own deadline (the protocol handler's publish
// fan-out) gets the wrapper out of the way entirely, and clearing the
// deadline hands control back to the wrapper's bound.
func TestLifecycleConnWriteRespectsCallerDeadline(t *testing.T) {
	rc := &recordingConn{}
	lc := &lifecycleConn{Conn: rc, writeTimeout: time.Second}

	future := time.Now().Add(5 * time.Second)
	if err := lc.SetWriteDeadline(future); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if n, err := lc.Write([]byte("payload")); err != nil || n != len("payload") {
		t.Fatalf("Write under caller deadline = (%d, %v), want (%d, nil)", n, err, len("payload"))
	}
	calls := rc.deadlineCalls()
	if len(calls) != 1 || !calls[0].Equal(future) {
		t.Fatalf("deadline calls = %v, want only the caller's arm — the wrapper must not re-arm or clear it", calls)
	}

	// clearing the deadline re-opens the wrapper's own bound
	if err := lc.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("SetWriteDeadline(zero): %v", err)
	}
	if _, err := lc.Write([]byte("more")); err != nil {
		t.Fatalf("Write under wrapper bound: %v", err)
	}
	calls = rc.deadlineCalls()
	if len(calls) != 4 {
		t.Fatalf("deadline calls = %v, want [caller arm, caller clear, wrapper arm, wrapper clear]", calls)
	}
	if !calls[1].IsZero() {
		t.Fatalf("calls[1] = %v, want the caller's clear", calls[1])
	}
	if calls[2].IsZero() {
		t.Fatal("calls[2] must be the wrapper's arm after the caller cleared")
	}
	if !calls[3].IsZero() {
		t.Fatalf("calls[3] = %v, want the wrapper's clear after its own write", calls[3])
	}
}

// TestLifecycleConnWritePassthroughWhenDisabled pins the off switch:
// writeTimeout 0 (the default) leaves every write and deadline untouched.
func TestLifecycleConnWritePassthroughWhenDisabled(t *testing.T) {
	rc := &recordingConn{}
	lc := &lifecycleConn{Conn: rc}

	if n, err := lc.Write([]byte("x")); err != nil || n != 1 {
		t.Fatalf("Write = (%d, %v), want (1, nil)", n, err)
	}
	if calls := rc.deadlineCalls(); len(calls) != 0 {
		t.Fatalf("deadline calls = %v, want none with writeTimeout disabled", calls)
	}
}

// TestHandleConnectionBoundsResponseWrite drives the audit scenario end to
// end: a handler answers a wedged client (nothing ever reads the peer side)
// and the response write must fail within the configured bound instead of
// pinning the handler goroutine forever, surfacing as a pipeline exception.
func TestHandleConnectionBoundsResponseWrite(t *testing.T) {
	exceptions := make(chan any, 1)
	group := &WorkerGroup{eventListener: nopEventListener{}, registry: NewConnectionRegistry()}
	w := NewWorker(context.Background(), "w", group.eventListener,
		func(p handler.Pipeline) error {
			// Run() copies the group's WriteTimeout into each lifecycleConn;
			// the test builds lc itself, so the bound lands there directly
			_ = p.AddLast(&exceptRecorder{ch: exceptions}, &writingInbound{payload: make([]byte, 4096)})
			return nil
		},
		false, 0, group.registry, group)
	group.handlerStarted()
	w.count.Add(1)

	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }() // nothing ever reads this side
	lc := &lifecycleConn{Conn: c1, writeTimeout: 120 * time.Millisecond}

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.handleConnection(lc)
	}()
	select {
	case ex := <-exceptions:
		if ex == nil {
			t.Fatal("the wedged write must surface an exception, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the response write never failed; the wedged-client hang is back")
	}
	<-done
	if !lc.closed.Load() {
		t.Fatal("the failed write must have closed the connection")
	}
	if got := group.registry.Len(); got != 0 {
		t.Fatalf("registry holds %d connections, want 0 after the handler unwound", got)
	}
	if !group.AwaitDone(time.Second) {
		t.Fatal("the handler slot was never released")
	}
}
