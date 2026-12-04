package websocketauth

import (
	"testing"
	"time"
)

// noopCloser is a closer that does nothing, so the benchmark measures only registry work.
type noopCloser struct{}

func (noopCloser) closeWith(CloseReason) {}

func BenchmarkSweep10000Connections(b *testing.B) {
	const connections = 10000

	validator := newFakeValidator()
	for i := range connections {
		validator.valid[id(i)] = true
	}

	registry := newRegistry(validator, time.Hour, time.Hour, 0, testTick)
	for i := range connections {
		registry.add(id(i), noopCloser{})
	}

	onClose := func(CloseReason) {}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		registry.sweep(onClose)
	}

	b.StopTimer()

	if registry.len() != connections {
		b.Fatalf("expected %d connections to remain, got %d", connections, registry.len())
	}
}

func BenchmarkCheck10000Connections(b *testing.B) {
	const connections = 10000

	validator := newFakeValidator()
	registry := newRegistry(validator, time.Hour, time.Hour, 0, testTick)

	states := make([]*sessionState, connections)
	for i := range connections {
		sessionID := id(i)
		validator.valid[sessionID] = true
		states[i] = registry.add(sessionID, noopCloser{})
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		if reason := registry.check(states[i%connections]); reason != "" {
			b.Fatalf("unexpected close reason %q", reason)
		}
	}
}

func id(i int) string {
	return "session-" + itoa(i)
}

// itoa avoids pulling strconv into the hot benchmark setup.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}

	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}

	return string(buf[pos:])
}
