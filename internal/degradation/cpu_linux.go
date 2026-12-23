//go:build linux

package degradation

import (
	"syscall"
	"time"
)

type linuxCPUReader struct{}

// NewCPUReader returns the Linux process CPU reader based on
// getrusage(RUSAGE_SELF) user plus system time in microseconds.
func NewCPUReader() CPUReader { return linuxCPUReader{} }

func (linuxCPUReader) Read() (time.Duration, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, ErrCPUSignalUnsupported
	}
	seconds := int64(usage.Utime.Sec) + int64(usage.Stime.Sec)
	micros := int64(usage.Utime.Usec) + int64(usage.Stime.Usec)
	return time.Duration(seconds)*time.Second + time.Duration(micros)*time.Microsecond, nil
}
