package utils

// AssertWrite panics on a failed write, converting the error into a
// pipeline exception at the write boundary. There is no length to check:
// the io.Writer contract makes a non-nil error mandatory whenever fewer
// bytes than requested were written, so err alone is the complete signal.
func AssertWrite(err error) {
	if err != nil {
		panic(err)
	}
}
