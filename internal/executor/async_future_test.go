package executor

import (
	"context"
	"testing"
	"time"
)

func TestNewFuture(t *testing.T) {
	f := NewFuture[string](context.Background(), func(ctx context.Context) (string, error) {
		time.Sleep(3 * time.Second)
		return "------", nil
	})
	go f.Do()
	ret, err := f.GetWithTimeout(3 * time.Second)
	if err != nil {
		t.Logf("err: %+v\n", err)
	} else {
		t.Logf("result: %+v\n", ret)
	}
}

// TestDoReleasesDerivedContext pins the leak fix: a future that completes
// normally must release its derived context — WithCancel children stay
// registered with their parent until cancelled, so an unreleased one pins
// its allocation past completion and a busy executor grows without bound —
// and releasing it must not flip IsCancelled.
func TestDoReleasesDerivedContext(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	childDone := make(chan struct{})
	f := NewFuture[int](parent, func(ctx context.Context) (int, error) {
		go func() {
			<-ctx.Done()
			close(childDone)
		}()
		return 42, nil
	})
	f.Do()
	if got, err := f.Get(); err != nil || got != 42 {
		t.Fatalf("Get() = (%d, %v), want (42, nil)", got, err)
	}
	select {
	case <-childDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Do never released the derived context; completed futures keep leaking it")
	}
	if f.IsCancelled() {
		t.Fatal("a successfully completed future must not report cancelled")
	}
}

// TestIsCancelledReportsParentShutdown: cancelling the surrounding context
// (an executor stop) must still flip IsCancelled even though nobody called
// Cancel on the future itself.
func TestIsCancelledReportsParentShutdown(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	f := NewFuture[int](parent, func(context.Context) (int, error) {
		return 1, nil
	})
	if f.IsCancelled() {
		t.Fatal("a fresh future must not report cancelled")
	}
	cancelParent()
	if !f.IsCancelled() {
		t.Fatal("cancelling the surrounding ctx must report cancelled")
	}
}

// TestLateCancelStillFlipsIsCancelled pins the preserved semantics of a
// Cancel arriving after successful completion: the result stands, but
// IsCancelled reports the request.
func TestLateCancelStillFlipsIsCancelled(t *testing.T) {
	f := NewFuture[int](context.Background(), func(context.Context) (int, error) {
		return 7, nil
	})
	f.Do()
	f.Cancel()
	if !f.IsCancelled() {
		t.Fatal("a late Cancel must still flip IsCancelled")
	}
	if got, err := f.Get(); err != nil || got != 7 {
		t.Fatalf("Get() = (%d, %v), want the untouched (7, nil)", got, err)
	}
}
