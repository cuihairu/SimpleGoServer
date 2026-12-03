package handler

import (
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

// assertPeerClosed reads the peer until the far end closes: data instead
// of a close and a never-closed conn (deadline) both fail the test, so
// only a genuine close satisfies it.
func assertPeerClosed(t *testing.T, peer net.Conn, msg string) {
	t.Helper()
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err := peer.Read(make([]byte, 1))
	if err == nil {
		t.Fatalf("%s (peer received data instead of a close)", msg)
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("%s (peer was never closed)", msg)
	}
}

// readRecorder is an inbound handler that logs its name and keeps the
// inbound event propagating towards the tail.
type readRecorder struct {
	name   string
	events *[]string
}

func (r *readRecorder) HandleRead(ctx InboundContext, message Message) {
	*r.events = append(*r.events, r.name)
	ctx.HandleRead(message)
}

// writeRecorder is an outbound handler that logs its name and keeps the
// outbound event propagating towards the head.
type writeRecorder struct {
	name   string
	events *[]string
}

func (r *writeRecorder) HandleWrite(ctx OutboundContext, message Message) {
	*r.events = append(*r.events, r.name)
	ctx.HandleWrite(message)
}

// newTestPipeline wires the pipeline to an in-memory pipe whose peer is
// drained in the background: a FireWrite test that reaches the head
// sentinel writes through to it, and the pipe's synchronous semantics
// would otherwise block that write forever.
func newTestPipeline(t *testing.T) *LinkedPipeline {
	t.Helper()
	p, _ := newTestPipelineWithPeer(t)
	return p
}

// newTestPipelineWithPeer also hands back the far end of the pipe so tests
// can assert on what actually reached the connection. A drain goroutine
// consumes the peer: a FireWrite test that reaches the head sentinel
// writes through to it, and the pipe's synchronous semantics would
// otherwise block that write forever. Tests that read the peer themselves
// should use rawTestPipeline instead.
func newTestPipelineWithPeer(t *testing.T) (*LinkedPipeline, net.Conn) {
	t.Helper()
	conn, peer := net.Pipe()
	t.Cleanup(func() {
		_ = conn.Close()
		_ = peer.Close()
	})
	go func() {
		for {
			buf := make([]byte, 512)
			if _, err := peer.Read(buf); err != nil {
				return
			}
		}
	}()
	return NewPipeline(conn), peer
}

// rawTestPipeline wires a pipeline to a pipe without a drain goroutine:
// the returned peer is the test's to read, including detecting a closed
// connection as EOF.
func rawTestPipeline(t *testing.T) (*LinkedPipeline, net.Conn) {
	t.Helper()
	conn, peer := net.Pipe()
	t.Cleanup(func() {
		_ = conn.Close()
		_ = peer.Close()
	})
	return NewPipeline(conn), peer
}

func TestPipelineIndexLookups(t *testing.T) {
	p := newTestPipeline(t)
	a := &readRecorder{name: "a"}
	b := &readRecorder{name: "b"}
	p.AddLast(a, b)

	// index space: head sentinel = 0, then a, b, tail sentinel
	isB := func(h Handler) bool { return h == Handler(b) }
	if got := p.IndexOf(isB); got != 2 {
		t.Fatalf("IndexOf(b) = %d, want 2", got)
	}
	if got := p.LastIndexOf(isB); got != 2 {
		t.Fatalf("LastIndexOf(b) = %d, want 2", got)
	}
	// regression: LastIndexOf used to walk tail.next (nil) and report -1
	// for every node except the tail sentinel
	isA := func(h Handler) bool { return h == Handler(a) }
	if got := p.LastIndexOf(isA); got != 1 {
		t.Fatalf("LastIndexOf(a) = %d, want 1", got)
	}
	ctxB := p.ContextAt(2)
	if ctxB == nil || ctxB.Handler() != Handler(b) {
		t.Fatalf("ContextAt(2) = %v, want b's context", ctxB)
	}
	if p.ContextAt(p.Size()) != nil || p.ContextAt(-1) != nil {
		t.Fatal("ContextAt out of range must return nil")
	}
}

func TestPipelinePropagationDirections(t *testing.T) {
	p := newTestPipeline(t)
	reads := &[]string{}
	writes := &[]string{}
	in1 := &readRecorder{name: "in1", events: reads}
	in2 := &readRecorder{name: "in2", events: reads}
	out1 := &writeRecorder{name: "out1", events: writes}
	out2 := &writeRecorder{name: "out2", events: writes}
	p.AddLast(in1, out1, in2, out2)

	p.FireRead([]byte("payload"))
	// inbound flows head → tail
	wantReads := []string{"in1", "in2"}
	if len(*reads) != 2 || (*reads)[0] != wantReads[0] || (*reads)[1] != wantReads[1] {
		t.Fatalf("inbound order = %v, want %v", *reads, wantReads)
	}

	p.FireWrite([]byte("payload"))
	// outbound flows tail → head
	wantWrites := []string{"out2", "out1"}
	if len(*writes) != 2 || (*writes)[0] != wantWrites[0] || (*writes)[1] != wantWrites[1] {
		t.Fatalf("outbound order = %v, want %v", *writes, wantWrites)
	}
}

func TestPipelineAddHandlerInsertsAfterPosition(t *testing.T) {
	p := newTestPipeline(t)
	a := &readRecorder{name: "a"}
	b := &readRecorder{name: "b"}
	p.AddLast(a, b)
	x := &readRecorder{name: "x"}
	p.AddHandler(1, x) // inserts after the node at position 1 (a), i.e. between a and b
	isX := func(h Handler) bool { return h == Handler(x) }
	if got := p.IndexOf(isX); got != 2 {
		t.Fatalf("IndexOf(x) = %d, want 2", got)
	}
	if p.Size() != 5 { // head + a + x + b + tail
		t.Fatalf("Size() = %d, want 5", p.Size())
	}
}

// TestAddFirstKeepsArgumentOrder pins the structural half of the fix:
// AddFirst(a, b) yields head→a→b — the order the caller wrote, mirror
// image of AddLast(a, b). Forward insertion used to reverse the pair, so
// the last-named handler ended up closest to the head.
func TestAddFirstKeepsArgumentOrder(t *testing.T) {
	p := newTestPipeline(t)
	a := &readRecorder{name: "a"}
	b := &readRecorder{name: "b"}
	p.AddFirst(a, b)

	// index space: head sentinel = 0, then a, b, tail sentinel
	isA := func(h Handler) bool { return h == Handler(a) }
	if got := p.IndexOf(isA); got != 1 {
		t.Fatalf("IndexOf(a) = %d, want 1", got)
	}
	isB := func(h Handler) bool { return h == Handler(b) }
	if got := p.IndexOf(isB); got != 2 {
		t.Fatalf("IndexOf(b) = %d, want 2", got)
	}
}

// TestAddFirstPropagationOrder checks the observable half: inbound events
// visit the handlers in the argument order AddFirst was given. AddLast
// already fires [a b] (see TestPipelinePropagationDirections), so matching
// it here is the AddFirst/AddLast mirror parity. AddHandler(0, ...) must
// inherit the rule through its delegation to AddFirst.
func TestAddFirstPropagationOrder(t *testing.T) {
	assertOrder := func(t *testing.T, add func(p *LinkedPipeline, a, b Handler)) {
		t.Helper()
		p := newTestPipeline(t)
		events := &[]string{}
		a := &readRecorder{name: "a", events: events}
		b := &readRecorder{name: "b", events: events}
		add(p, a, b)
		p.FireRead([]byte("payload"))
		if got := *events; len(got) != 2 || got[0] != "a" || got[1] != "b" {
			t.Fatalf("inbound order = %v, want [a b]", got)
		}
	}
	assertOrder(t, func(p *LinkedPipeline, a, b Handler) { p.AddFirst(a, b) })
	assertOrder(t, func(p *LinkedPipeline, a, b Handler) { p.AddHandler(0, a, b) })
}

func TestNodeContextAttachment(t *testing.T) {
	p := newTestPipeline(t)
	h := &readRecorder{name: "a"}
	p.AddLast(h)
	ctx, ok := p.ContextAt(1).(*NodeContext)
	if !ok {
		t.Fatal("ContextAt(1) is not a *NodeContext")
	}

	ctx.SetAttachment("first")
	if got := ctx.Attachment(); got != "first" {
		t.Fatalf("Attachment() = %v, want first", got)
	}

	// handlers on different goroutines may touch the attachment concurrently
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				ctx.SetAttachment(j)
				_ = ctx.Attachment()
			}
		}()
	}
	wg.Wait()
}

// TestPipelineIndexLookupMisses covers the not-found tails of IndexOf and
// LastIndexOf: a predicate nothing matches must fall off the scan and
// report -1 from both directions.
func TestPipelineIndexLookupMisses(t *testing.T) {
	p := newTestPipeline(t)
	p.AddLast(&readRecorder{}, &writeRecorder{})

	if got := p.IndexOf(func(h Handler) bool { return false }); got != -1 {
		t.Fatalf("IndexOf miss = %d, want -1", got)
	}
	if got := p.LastIndexOf(func(h Handler) bool { return false }); got != -1 {
		t.Fatalf("LastIndexOf miss = %d, want -1", got)
	}
}

// TestPipelineContextAtDefensiveBounds drives the mid-scan guard with a
// pipeline whose size disagrees with its chain — a state reachable only
// through misuse, but the guard exists precisely for it.
func TestPipelineContextAtDefensiveBounds(t *testing.T) {
	p := NewPipeline(nil) // sentinels only, no handlers between them
	p.size = 5            // lie about the chain length
	if got := p.ContextAt(3); got != nil {
		t.Fatalf("ContextAt past the real chain = %v, want nil", got)
	}
}

// TestPipelineAddPanicsOnInvalidInput pins the panic contracts: nil
// handlers and out-of-range positions must panic rather than corrupt the
// chain.
func TestPipelineAddPanicsOnInvalidInput(t *testing.T) {
	p := newTestPipeline(t)

	mustPanic := func(name string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s did not panic", name)
			}
		}()
		f()
	}
	mustPanic("AddFirst(nil)", func() { p.AddFirst(nil) })
	mustPanic("AddLast(nil)", func() { p.AddLast(nil) })
	mustPanic("AddHandler(nil)", func() { p.AddHandler(0, nil) })
	mustPanic("AddHandler(-1)", func() { p.AddHandler(-1, &readRecorder{}) })
	mustPanic("AddHandler(past end)", func() { p.AddHandler(p.Size()+1, &readRecorder{}) })
}

// TestWithDefaultPipeline covers the package's default initializer: a nil
// pipeline is rejected, a real one gains the error handler as its last
func TestWithDefaultPipeline(t *testing.T) {
	if err := WithDefaultPipeline(nil); err == nil {
		t.Fatal("WithDefaultPipeline(nil) must fail")
	}
	p := newTestPipeline(t)
	if err := WithDefaultPipeline(p); err != nil {
		t.Fatalf("WithDefaultPipeline(): %v", err)
	}
	last := p.ContextAt(p.Size() - 2) // tail sentinel sits at Size()-1
	if _, ok := last.Handler().(*ErrorHandler); !ok {
		t.Fatalf("last handler = %T, want *ErrorHandler", last.Handler())
	}
}

// TestNewErrorHandlerSingleton pins the lazy singleton: repeated calls
// return the same instance. Two explicit variables rather than a
// doubled call expression, so the intent reads as identity comparison.
func TestNewErrorHandlerSingleton(t *testing.T) {
	first, second := NewErrorHandler(), NewErrorHandler()
	if first != second {
		t.Fatal("NewErrorHandler() must return the same instance")
	}
}

// TestWithDefaultPipelineClosesConnOnUnhandledException pins the default
// pipeline's terminal behavior: its logging ErrorHandler is the first
// ExceptionHandler, so the tail sentinel never sees the event — the
// handler itself must close the conn (the TailHeader contract), or an
// exception wedges the connection open with every write failing forever.
func TestWithDefaultPipelineClosesConnOnUnhandledException(t *testing.T) {
	p, peer := rawTestPipeline(t)
	if err := WithDefaultPipeline(p); err != nil {
		t.Fatalf("WithDefaultPipeline(): %v", err)
	}
	_ = captureStderr(t, func() { p.FireException("wedged") })

	assertPeerClosed(t, peer, "the default pipeline must close the conn on an unhandled exception")
}

// panickingWriter blows up inside HandleWrite so NodeContext.Write's
// recover path fires and forwards the panic down the pipeline as an
// exception.
type panickingWriter struct{}

func (panickingWriter) HandleWrite(OutboundContext, Message) {
	panic("boom from outbound")
}

// TestNodeContextWriteRecoversHandlerPanic: a panic inside an outbound
// handler must not escape Write — it becomes a pipeline exception picked
// up by the first inbound
func TestNodeContextWriteRecoversHandlerPanic(t *testing.T) {
	p := newTestPipeline(t)
	var events []string
	guard := &exceptionRecorder{name: "guard", events: &events}
	p.AddLast(guard)                   // [head, guard, tail]
	p.AddHandler(1, panickingWriter{}) // [head, guard, panicW, tail]
	p.AddHandler(2, &readRecorder{})   // [head, guard, panicW, reader, tail]

	reader := p.ContextAt(3)
	reader.Write("hello")

	if len(events) != 1 || events[0] != "guard" {
		t.Fatalf("exception events = %v, want [guard] — the panic must reach the first inbound handler", events)
	}
}

// TestFireWriteRecoversHandlerPanic pins the write-boundary contract from
// the other entry point: FireWrite lands on the tail sentinel's
// HandleWrite, and a panic raised by an outbound handler must become an
// exception event — not escape into whatever goroutine fired the write.
func TestFireWriteRecoversHandlerPanic(t *testing.T) {
	p := newTestPipeline(t)
	var events []string
	guard := &exceptionRecorder{name: "guard", events: &events}
	p.AddLast(guard)                   // [head, guard, tail]
	p.AddHandler(1, panickingWriter{}) // [head, guard, panicW, tail]

	p.FireWrite("hello")

	if len(events) != 1 || events[0] != "guard" {
		t.Fatalf("exception events = %v, want [guard] — FireWrite must convert the panic into an exception event", events)
	}
}

// TestHandleWriteRecoversHandlerPanic checks the boundary on a mid-chain
// node: any context's HandleWrite is the method FireWrite reaches through
// the tail, and a caller invoking it from their own goroutine gets the
// same panic-to-exception conversion.
func TestHandleWriteRecoversHandlerPanic(t *testing.T) {
	p := newTestPipeline(t)
	var events []string
	guard := &exceptionRecorder{name: "guard", events: &events}
	p.AddLast(guard)                   // [head, guard, tail]
	p.AddHandler(1, panickingWriter{}) // [head, guard, panicW, tail]
	p.AddHandler(2, &readRecorder{})   // [head, guard, panicW, reader, tail]

	reader := p.ContextAt(3).(OutboundContext)
	reader.HandleWrite([]byte("payload"))

	if len(events) != 1 || events[0] != "guard" {
		t.Fatalf("exception events = %v, want [guard] — HandleWrite must convert the panic into an exception event", events)
	}
}
