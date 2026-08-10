//go:build unix

package main

import (
	"runtime"
	"syscall"
	"time"
)

// processCPUTime returns user + system CPU consumed by this process. Compared
// against wall-clock time it says whether a sharded run is actually using the
// cores it was given, or waiting on I/O.
func processCPUTime() (time.Duration, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	return time.Duration(ru.Utime.Nano()) + time.Duration(ru.Stime.Nano()), true
}

// peakRSSBytes returns the high water mark of resident memory — the number that
// decides whether a job fits inside a container limit.
//
// ru_maxrss is in kilobytes on Linux and in bytes on Darwin and the BSDs. The
// difference is not documented in one place anywhere, and getting it wrong is a
// silent factor of 1024, so it is spelled out here.
func peakRSSBytes() (uint64, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	if ru.Maxrss <= 0 {
		return 0, false
	}
	if runtime.GOOS == "linux" {
		return uint64(ru.Maxrss) * 1024, true
	}
	return uint64(ru.Maxrss), true
}
