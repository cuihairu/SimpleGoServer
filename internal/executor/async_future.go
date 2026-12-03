package executor

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type AsyncFuture[T any] struct {
	result     T
	err        error
	f          func(ctx context.Context) (T, error)
	ctx        context.Context
	parentDone <-chan struct{} // captured at construction: the only Done channel IsCancelled may consult (see IsCancelled)
	cancel     context.CancelFunc
	// cancelled records that an explicit cancel was requested (Cancel, a
	// GetWithTimeout timeout, or a late Cancel after completion); guarded
	// by rwMutex like the result it accompanies.
	cancelled bool
	running   atomic.Bool
	rwMutex   sync.RWMutex
	doneCh    chan struct{}
}

func NewFuture[T any](ctx context.Context, f ActionWithReturn[T]) *AsyncFuture[T] {
	cancelCtx, cancel := context.WithCancel(ctx) // #nosec G118 -- cancel is stored and invoked on every resolution path: Do releases the derived ctx once the action has returned, and cancelWithErr covers Cancel, GetWithTimeout and Submit-after-stop
	return &AsyncFuture[T]{
		ctx:        cancelCtx,
		parentDone: ctx.Done(),
		cancel:     cancel,
		f:          f,
		doneCh:     make(chan struct{}),
	}
}

func (f *AsyncFuture[T]) Do() {
	if f.running.Swap(true) {
		return
	}
	result, err := f.f(f.ctx)
	f.rwMutex.Lock()
	select {
	case <-f.doneCh:
		// a Cancel racing the run already resolved the future — keep that
		// result, and its cancelWithErr already released the derived ctx
		f.rwMutex.Unlock()
		return
	default:
	}
	f.result = result
	f.err = err
	close(f.doneCh)
	f.rwMutex.Unlock()
	// release the derived context now that the future is resolved:
	// WithCancel children stay registered with their parent until
	// cancelled, so an unreleased one pins ~115 bytes past completion and
	// a busy executor grows without bound. cancel is safe to repeat and
	// touches no future state.
	f.cancel()
}

func (f *AsyncFuture[T]) Get() (T, error) {
	<-f.doneCh
	return f.result, f.err
}

func (f *AsyncFuture[T]) GetWithTimeout(timeout time.Duration) (T, error) {
	select {
	case <-f.doneCh:
		return f.result, f.err
	case <-time.After(timeout):
		err := fmt.Errorf("timeout")
		f.cancelWithErr(err)
		// result stays untouched here on purpose: Do() may be writing it
		// right now (its write is lock-guarded, this read would not be)
		var zero T
		return zero, err
	}
}

func (f *AsyncFuture[T]) Cancel() {
	f.cancelWithErr(fmt.Errorf("cancelled"))
}

func (f *AsyncFuture[T]) cancelWithErr(err error) {
	// cancelling the ctx is safe to repeat and lets a still-running task
	// observe the cancellation
	f.cancel()
	f.rwMutex.Lock()
	defer f.rwMutex.Unlock()
	// recorded before the resolved check on purpose: a Cancel arriving
	// after a successful completion still flips IsCancelled, matching the
	// ctx-based behaviour this flag replaced
	f.cancelled = true
	select {
	case <-f.doneCh:
		return // already resolved by Do or an earlier cancel
	default:
	}
	var zero T
	f.result = zero
	f.err = err
	close(f.doneCh)
}

// IsCancelled reports whether cancellation was requested for this future —
// explicitly (Cancel, a GetWithTimeout timeout) or implicitly by the
// surrounding context being cancelled (an executor stop). It deliberately
// does not consult the future's own derived ctx: Do releases that ctx on
// completion, and a ctx released by success must not read as cancelled.
func (f *AsyncFuture[T]) IsCancelled() bool {
	select {
	case <-f.parentDone:
		return true
	default:
	}
	f.rwMutex.RLock()
	defer f.rwMutex.RUnlock()
	return f.cancelled
}

// IsDone reports whether the future has resolved — Get would return
// immediately. Done here always means "doneCh is closed": done and
// cancelled used to be conflated, with cancelled futures reporting done
// while Get still blocked forever on an unclosed doneCh.
func (f *AsyncFuture[T]) IsDone() bool {
	select {
	case <-f.doneCh:
		return true
	default:
		return false
	}
}
