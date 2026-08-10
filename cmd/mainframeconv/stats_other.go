//go:build !unix

package main

import "time"

// Platforms without getrusage report timing and Go heap figures only; the CPU
// and peak-RSS lines are omitted rather than guessed at.
func processCPUTime() (time.Duration, bool) { return 0, false }

func peakRSSBytes() (uint64, bool) { return 0, false }
