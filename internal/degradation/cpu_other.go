//go:build !linux

package degradation

import "time"

type unsupportedCPUReader struct{}

// NewCPUReader returns a reader that reports process CPU measurement as
// unsupported on non-Linux platforms.
func NewCPUReader() CPUReader { return unsupportedCPUReader{} }

func (unsupportedCPUReader) Read() (time.Duration, error) {
	return 0, ErrCPUSignalUnsupported
}
