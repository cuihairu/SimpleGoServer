package proto

import (
	"bytes"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cuihairu/simplegoserver/pkg/handler"
)

// guardedConn is the server end of a publish connection that can wedge: it
// serves queued inbound frames, parks the PUBLISH write carrying the wedge
// marker until its gate releases, models the kernel write-deadline semantics
// (a parked write fails when its deadline fires), and counts the PUBLISH
// writes that entered the socket — one token per entry, so a test can wait
// for a given publisher to reach its write and then watch whether another
// publisher can enter the socket at all while it is parked there.
type guardedConn struct {
	queue  []byte
	marker []byte
	parked chan struct{}
	gate   chan struct{}

	entered       chan struct{}
	publishWrites atomic.Int32

	mu       sync.Mutex
	wd       time.Time
	zeroSeen atomic.Bool

	logMu sync.Mutex
	log   [][]byte
}

func newGuardedConn(queue []byte, marker string) *guardedConn {
	return &guardedConn{
		queue:   queue,
		marker:  []byte(marker),
		parked:  make(chan struct{}),
		gate:    make(chan struct{}),
		entered: make(chan struct{}, 4),
	}
}

func (g *guardedConn) Read(p []byte) (int, error) {
	if len(g.queue) > 0 {
		n := copy(p, g.queue)
		g.queue = g.queue[n:]
		return n, nil
	}
	<-g.parked
	return 0, net.ErrClosed
}

func (g *guardedConn) Write(p []byte) (int, error) {
	g.mu.Lock()
	dl := g.wd
	g.mu.Unlock()
	if len(p) >= HeaderSize && FrameType(p[0]) == PUBLISH {
		// only the deadline-guarded writes are under test; subscribe acks
		// travel through the pipeline and legitimately carry no deadline
		if dl.IsZero() {
			g.zeroSeen.Store(true)
		}
		g.publishWrites.Add(1)
		select {
		case g.entered <- struct{}{}:
		default:
		}
	}
	if bytes.Contains(p, g.marker) {
		// kernel semantics for a wedged peer: the write fails when its
		// deadline fires; with no deadline armed it parks until released
		var timer *time.Timer
		if !dl.IsZero() {
			timer = time.NewTimer(time.Until(dl))
			defer timer.Stop()
		}
		select {
		case <-g.gate:
			return len(p), nil
		case <-timer.C:
			return 0, os.ErrDeadlineExceeded
		}
	}
	g.logMu.Lock()
	g.log = append(g.log, append([]byte(nil), p...))
	g.logMu.Unlock()
	return len(p), nil
}

func (g *guardedConn) SetWriteDeadline(t time.Time) error {
	g.mu.Lock()
	g.wd = t
	g.mu.Unlock()
	return nil
}

func (g *guardedConn) wireLog() [][]byte {
	g.logMu.Lock()
	defer g.logMu.Unlock()
	return append([][]byte(nil), g.log...)
}

func (g *guardedConn) Close() error {
	select {
	case <-g.parked:
	default:
		close(g.parked)
	}
	return nil
}
func (g *guardedConn) LocalAddr() net.Addr             { return nil }
func (g *guardedConn) RemoteAddr() net.Addr            { return nil }
func (g *guardedConn) SetDeadline(time.Time) error     { return nil }
func (g *guardedConn) SetReadDeadline(time.Time) error { return nil }

// TestPublishWritesOnOneConnAreSerialized pins the per-connection write
// guard: the write deadline is state on the conn, so while one topic's
// fan-out is parked inside its write, another topic's fan-out must not be
// able to enter the socket at all — its deadline clear would otherwise land
// after that parked write armed its own, leaving it with no deadline and
// holding its topic's publish gate until the peer gave up.
func TestPublishWritesOnOneConnAreSerialized(t *testing.T) {
	realTimeout := publishWriteTimeout
	publishWriteTimeout = 800 * time.Millisecond
	t.Cleanup(func() { publishWriteTimeout = realTimeout })

	ph := NewProtocolHandler(echoHandler)
	t.Cleanup(ph.Close)

	subA, _ := Encode(mustFrame(EncodeJSON(SUBSCRIBE, 1, "guard-a", nil)))
	subB, _ := Encode(mustFrame(EncodeJSON(SUBSCRIBE, 2, "guard-b", nil)))
	conn := newGuardedConn(append(append([]byte{}, subA...), subB...), "wedge")
	pipeline := handler.NewPipeline(conn)
	_ = pipeline.AddLast(NewFrameCodec(), ph)
	pumped := make(chan struct{})
	go func() {
		defer close(pumped)
		for {
			pipeline.FireRead(conn)
			if _, err := conn.Read(make([]byte, 0)); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = conn.Close()
		<-pumped
	})

	// subscribed once both subscribe acks reached the wire
	deadline := time.Now().Add(2 * time.Second)
	for len(conn.wireLog()) < 2 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if len(conn.wireLog()) < 2 {
		t.Fatal("both subscribe acks never reached the wire")
	}

	aDone := make(chan error, 1)
	go func() {
		_, err := ph.Publish("guard-a", "wedge")
		aDone <- err
	}()
	// wait until publisher A is parked inside its fan-out write
	select {
	case <-conn.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher A never reached its socket write")
	}

	bDone := make(chan int, 1)
	go func() { bDone <- mustPublish(t, ph, "guard-b", "other") }()

	// while A stays parked, B must be waiting for the connection guard, not
	// writing into the same socket; only one PUBLISH write may have entered
	window := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(window) && !conn.zeroSeen.Load() {
		if conn.publishWrites.Load() > 1 {
			t.Fatal("second publisher entered the socket while the first was still parked in its write; the per-connection write guard is missing")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if conn.publishWrites.Load() > 1 {
		t.Fatal("second publisher entered the socket while the first was still parked in its write; the per-connection write guard is missing")
	}
	if conn.zeroSeen.Load() {
		t.Fatal("a publish write entered the socket with no write deadline armed")
	}

	close(conn.gate)
	var aErr error
	select {
	case aErr = <-aDone:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher A did not finish after its gate released")
	}
	if aErr != nil {
		t.Fatalf("publisher A: %v", aErr)
	}
	select {
	case delivered := <-bDone:
		if delivered != 1 {
			t.Fatalf("publisher B delivered %d subscriber, want 1", delivered)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("publisher B never finished while its deadline clear could not be wiped")
	}
	if conn.zeroSeen.Load() {
		t.Fatal("a publish write entered the socket with no write deadline armed")
	}
}

func mustPublish(t *testing.T, ph *ProtocolHandler, topic, body string) int {
	t.Helper()
	delivered, err := ph.Publish(topic, body)
	if err != nil {
		t.Errorf("publish to %q: %v", topic, err)
	}
	return delivered
}
