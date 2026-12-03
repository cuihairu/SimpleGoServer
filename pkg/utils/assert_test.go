package utils

import (
	"errors"
	"testing"
)

// TestAssertWrite covers the write guard HeadHandler runs every
// connection write through: a nil error passes silently, any error panics.
// Short writes need no separate guard — the io.Writer contract turns them
// into a non-nil error before they reach here.
func TestAssertWrite(t *testing.T) {
	AssertWrite(nil) // must not panic

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("a failed write must panic through AssertWrite")
		}
	}()
	AssertWrite(errors.New("broken pipe"))
}
