package proto

import (
	"net"
	"strconv"
	"testing"
	"time"
)

// handshakeVia runs HELLO on conn so it owns a session — the topic bound
// and the refcount both key off the session, not the bare connection.
func handshakeVia(t *testing.T, p *ProtocolHandler, conn net.Conn) {
	t.Helper()
	frame, err := EncodeJSON(HELLO, 0, "hello", &HelloRequest{Versions: []int{ProtocolVersion}})
	if err != nil {
		t.Fatalf("EncodeJSON(HELLO): %v", err)
	}
	p.HandleRead(&inboundContextStub{conn: conn}, frame)
}

// subscribeVia builds a SUBSCRIBE frame and drives it through HandleRead
// with a stub context bound to conn.
func subscribeVia(t *testing.T, p *ProtocolHandler, conn net.Conn, topic string) {
	t.Helper()
	frame, err := EncodeJSON(SUBSCRIBE, 1, topic, nil)
	if err != nil {
		t.Fatalf("EncodeJSON(SUBSCRIBE %s): %v", topic, err)
	}
	p.HandleRead(&inboundContextStub{conn: conn}, frame)
}

func unsubscribeVia(t *testing.T, p *ProtocolHandler, conn net.Conn, topic string) {
	t.Helper()
	frame, err := EncodeJSON(UNSUBSCRIBE, 2, topic, nil)
	if err != nil {
		t.Fatalf("EncodeJSON(UNSUBSCRIBE %s): %v", topic, err)
	}
	p.HandleRead(&inboundContextStub{conn: conn}, frame)
}

// TestSubscribeBoundPerSession pins the topic key-space cap: a session can
// hold at most maxTopicsPerSession topics, a subscribe past the cap is
// refused without registering anything, and freeing a slot lets a new
// topic in.
func TestSubscribeBoundPerSession(t *testing.T) {
	p := NewProtocolHandler(echoHandler)
	t.Cleanup(func() { p.Close() })

	serverSide, clientSide := net.Pipe()
	t.Cleanup(func() {
		_ = serverSide.Close()
		_ = clientSide.Close()
	})
	handshakeVia(t, p, serverSide)

	for i := 0; i < maxTopicsPerSession; i++ {
		subscribeVia(t, p, serverSide, topicName(i))
	}
	subscribeVia(t, p, serverSide, topicName(maxTopicsPerSession)) // over the cap

	p.mu.RLock()
	token := p.connTokens[serverSide]
	registered := len(p.sessions[token].topics)
	_, refused := p.subs[topicName(maxTopicsPerSession)]
	_, lastAccepted := p.subs[topicName(maxTopicsPerSession-1)]
	refs := len(p.topicSessionRefs)
	p.mu.RUnlock()

	if registered != maxTopicsPerSession {
		t.Fatalf("session topics = %d, want the cap %d", registered, maxTopicsPerSession)
	}
	if refused {
		t.Fatal("the over-cap topic must not appear in the subscriber table")
	}
	if !lastAccepted {
		t.Fatal("the last in-cap topic must be a live subscriber")
	}
	if refs != maxTopicsPerSession {
		t.Fatalf("refcount keys = %d, want %d", refs, maxTopicsPerSession)
	}

	// freeing a slot admits a new topic
	unsubscribeVia(t, p, serverSide, topicName(0))
	subscribeVia(t, p, serverSide, topicName(maxTopicsPerSession))
	p.mu.RLock()
	registered = len(p.sessions[token].topics)
	_, admitted := p.subs[topicName(maxTopicsPerSession)]
	p.mu.RUnlock()
	if registered != maxTopicsPerSession || !admitted {
		t.Fatalf("after one unsubscribe+subscribe: topics = %d, over-cap topic admitted = %v", registered, admitted)
	}
}

// TestSessionTopicRefsTrackRecords pins the inverted index the O(1)
// sessionRecordsTopicLocked reads: counts follow the session-recorded set
// exactly — shared topics count once per session, idempotent resubscribes
// do not double-count, and the key disappears at zero.
func TestSessionTopicRefsTrackRecords(t *testing.T) {
	p := NewProtocolHandler(echoHandler)
	t.Cleanup(func() { p.Close() })

	c1, peer1 := net.Pipe()
	c2, peer2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = peer1.Close()
		_ = c2.Close()
		_ = peer2.Close()
	})
	handshakeVia(t, p, c1)
	handshakeVia(t, p, c2)

	subscribeVia(t, p, c1, "shared")
	subscribeVia(t, p, c2, "shared")
	subscribeVia(t, p, c1, "shared") // idempotent resubscribe must not double-count

	p.mu.RLock()
	refs := p.topicSessionRefs["shared"]
	p.mu.RUnlock()
	if refs != 2 {
		t.Fatalf("refs = %d, want 2 (one per session, resubscribe ignored)", refs)
	}

	unsubscribeVia(t, p, c1, "shared")
	p.mu.RLock()
	refs = p.topicSessionRefs["shared"]
	stillRecorded := p.sessionRecordsTopicLocked("shared")
	p.mu.RUnlock()
	if refs != 1 || !stillRecorded {
		t.Fatalf("after one unsubscribe: refs = %d, recorded = %v, want 1/true", refs, stillRecorded)
	}

	unsubscribeVia(t, p, c2, "shared")
	p.mu.RLock()
	_, keyLeft := p.topicSessionRefs["shared"]
	recorded := p.sessionRecordsTopicLocked("shared")
	p.mu.RUnlock()
	if keyLeft || recorded {
		t.Fatalf("at zero: key left = %v, recorded = %v, want both false", keyLeft, recorded)
	}

	// white-box pin of the O(1) contract: the lookup must consult the
	// refcount index, not walk p.sessions — a ref without a session is a
	// state the walk can never see
	p.topicSessionRefs["ghost"] = 1
	if !p.sessionRecordsTopicLocked("ghost") {
		t.Fatal("sessionRecordsTopicLocked must consult the refcount index")
	}
	delete(p.topicSessionRefs, "ghost")
}

// TestReapDropsTopicClaims pins the janitor half of the refcount: a
// session's claims die with it, so its topics' replay caches are released
// instead of being pinned by stale refs forever.
func TestReapDropsTopicClaims(t *testing.T) {
	p := NewProtocolHandler(echoHandler)
	t.Cleanup(func() { p.Close() })
	p.sessionTTL = 10 * time.Millisecond

	serverSide, clientSide := net.Pipe()
	t.Cleanup(func() {
		_ = serverSide.Close()
		_ = clientSide.Close()
	})

	handshakeVia(t, p, serverSide)
	subscribeVia(t, p, serverSide, "reap-topic")
	if _, err := p.Publish("reap-topic", "payload"); err != nil {
		t.Fatalf("Publish(): %v", err)
	}
	// disconnect the transport: HandleInactive clears the member set but
	// leaves the session (and its topic claims) alive for resume, so the
	// cached publish must survive for the catch-up
	p.HandleInactive(&inactiveContextStub{conn: serverSide}, nil)
	p.mu.RLock()
	cached := len(p.topicCache["reap-topic"])
	_, refKept := p.topicSessionRefs["reap-topic"]
	p.mu.RUnlock()
	if cached == 0 || !refKept {
		t.Fatalf("a session-recorded topic must keep cache and ref across disconnect: cached = %d, ref = %v", cached, refKept)
	}

	// reap the expired session: its claim dies, and with no subscribers
	// and no sessions recording the topic the cache must go
	time.Sleep(20 * time.Millisecond)
	p.reapExpiredSessions()
	p.mu.RLock()
	cachedAfter := len(p.topicCache["reap-topic"])
	_, refLeft := p.topicSessionRefs["reap-topic"]
	p.mu.RUnlock()
	if cachedAfter != 0 || refLeft {
		t.Fatalf("after reap: cached = %d, ref left = %v, want both gone", cachedAfter, refLeft)
	}
}

func topicName(i int) string {
	return "topic-" + strconv.Itoa(i)
}
