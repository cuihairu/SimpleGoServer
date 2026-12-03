package reactor

import (
	"runtime"
	"testing"
	"time"
)

// TestServerOptionsDefaults pins the accessor normalization: invalid or
// unconstrained worker counts collapse to NumCPU, and an empty listener
// falls back to the default address.
func TestServerOptionsDefaults(t *testing.T) {
	o := NewServerOptions()

	if got := o.GetNumWorkers(); got != runtime.NumCPU() {
		t.Fatalf("GetNumWorkers() = %d, want NumCPU (%d)", got, runtime.NumCPU())
	}

	o.NumWorkers = 2
	if got := o.GetNumWorkers(); got != 2 {
		t.Fatalf("GetNumWorkers() = %d, want the explicit 2", got)
	}

	o.NumWorkers = runtime.NumCPU() + 10
	if got := o.GetNumWorkers(); got != runtime.NumCPU() {
		t.Fatalf("GetNumWorkers() above NumCPU = %d, want it clamped to NumCPU", got)
	}

	o.NumWorkers = 1
	o.Multicore = true
	if got := o.GetNumWorkers(); got != runtime.NumCPU() {
		t.Fatalf("Multicore GetNumWorkers() = %d, want NumCPU", got)
	}

	o = NewServerOptions()
	o.Listener = ""
	if got := o.GetListener(); got != "tcp://127.0.0.1:8080" {
		t.Fatalf("GetListener() = %q, want the default address", got)
	}

	if o.GetLockThread() != false || o.GetMulticore() != false {
		t.Fatal("fresh options must report false for LockThread and Multicore")
	}
	o.Multicore = true
	o.LockThread = true
	if !o.GetMulticore() || !o.GetLockThread() {
		t.Fatal("accessors must report the set flags")
	}

	if got := o.GetWriteTimeout(); got != 0 {
		t.Fatalf("GetWriteTimeout() = %v, want 0 (disabled) on fresh options", got)
	}
	o.IdleTimeout = 90 * time.Second
	o.WriteTimeout = 10 * time.Second
	if got := o.GetWriteTimeout(); got != 10*time.Second {
		t.Fatalf("GetWriteTimeout() = %v, want the explicit 10s", got)
	}
	if got := o.GetIdleTimeout(); got != 90*time.Second {
		t.Fatalf("GetIdleTimeout() = %v, want the explicit 90s", got)
	}
}
