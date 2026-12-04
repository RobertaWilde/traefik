package websocketauth

import (
	"sync/atomic"
	"time"
)

// logicalClock is a monotonic tick counter.
// All session expiry and idle decisions compare ticks only, never wall-clock timestamps:
// a tick is the only time unit the registry reasons with, so expiry stays immune to jumps
// of the host clock (NTP corrections, manual changes).
type logicalClock struct {
	tick atomic.Int64
}

// start advances the clock by one tick every tickInterval until stop is called.
func (c *logicalClock) start(tickInterval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			c.tick.Add(1)
		}
	}
}

// now returns the current logical tick.
func (c *logicalClock) now() int64 {
	return c.tick.Load()
}

// advance moves the clock forward by n ticks. It is used by tests to drive expiry
// deterministically without relying on the wall-clock ticker.
func (c *logicalClock) advance(n int64) int64 {
	return c.tick.Add(n)
}

// ticks converts a duration to a number of ticks, rounded up so that a duration shorter than
// one tick still gets at least one tick of validity.
func ticks(duration, tickInterval time.Duration) int64 {
	if duration <= 0 || tickInterval <= 0 {
		return 0
	}

	return (int64(duration) + int64(tickInterval) - 1) / int64(tickInterval)
}
