package websocketauth

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeValidator is a controllable SessionValidator for tests.
type fakeValidator struct {
	valid map[string]bool
}

func newFakeValidator(ids ...string) *fakeValidator {
	v := &fakeValidator{valid: make(map[string]bool)}
	for _, id := range ids {
		v.valid[id] = true
	}
	return v
}

func (f *fakeValidator) Valid(id string) bool {
	return f.valid[id]
}

// fakeCloser records closeWith calls instead of touching a real connection.
type fakeCloser struct {
	reasons chan CloseReason
}

func newFakeCloser() *fakeCloser {
	return &fakeCloser{reasons: make(chan CloseReason, 8)}
}

func (f *fakeCloser) closeWith(reason CloseReason) {
	f.reasons <- reason
}

func (f *fakeCloser) expect(t *testing.T, want CloseReason) {
	t.Helper()
	select {
	case got := <-f.reasons:
		assert.Equal(t, want, got)
	case <-time.After(time.Second):
		t.Fatalf("expected close reason %q, got none", want)
	}
}

func (f *fakeCloser) expectNone(t *testing.T) {
	t.Helper()
	select {
	case got := <-f.reasons:
		t.Fatalf("unexpected close reason %q", got)
	default:
	}
}

const testTick = 100 * time.Millisecond

func newTestRegistry(t *testing.T, validator SessionValidator, ttl, revalidate, idle time.Duration) *registry {
	t.Helper()

	return newRegistry(validator, ttl, revalidate, idle, testTick)
}

func TestLogicalClockTicks(t *testing.T) {
	clock := &logicalClock{}
	require.Equal(t, int64(0), clock.now())

	require.Equal(t, int64(3), clock.advance(3))
	require.Equal(t, int64(3), clock.now())
}

func TestTicksRoundsUp(t *testing.T) {
	assert.Equal(t, int64(0), ticks(0, testTick))
	assert.Equal(t, int64(1), ticks(time.Millisecond, testTick))
	assert.Equal(t, int64(1), ticks(testTick, testTick))
	assert.Equal(t, int64(3), ticks(2*testTick+time.Millisecond, testTick))
}

func TestRegistryExpiresAfterTTL(t *testing.T) {
	validator := newFakeValidator("s1")
	registry := newTestRegistry(t, validator, 3*testTick, testTick, 0)
	closer := newFakeCloser()

	registry.add("s1", closer)
	require.Equal(t, 1, registry.len())

	// With no inbound frame, the connection stays registered before the TTL elapses.
	registry.clock.advance(2)
	assert.Equal(t, 1, registry.len())

	// The connection expires once the TTL is reached.
	registry.clock.advance(1)
	registry.sweep(func(CloseReason) {})
	closer.expect(t, ReasonSessionExpired)
	assert.Equal(t, 0, registry.len())
}

func TestRegistryMessagePhaseRenewal(t *testing.T) {
	validator := newFakeValidator("s1")
	registry := newTestRegistry(t, validator, 3*testTick, testTick, 0)
	closer := newFakeCloser()
	state := registry.add("s1", closer)

	// A data frame on every tick revalidates and slides the expiry window forward,
	// so an active session never expires even well past the original TTL.
	for range 10 {
		registry.clock.advance(1)
		assert.Equal(t, CloseReason(""), registry.check(state))
	}

	registry.sweep(func(CloseReason) {})
	closer.expectNone(t)
	assert.Equal(t, 1, registry.len())
}

func TestRegistryRevocationOnSweep(t *testing.T) {
	validator := newFakeValidator("s1")
	registry := newTestRegistry(t, validator, 10*testTick, testTick, 0)
	closer := newFakeCloser()
	registry.add("s1", closer)

	// A concurrent revocation makes the next revalidation fail.
	delete(validator.valid, "s1")
	registry.clock.advance(1)
	registry.sweep(func(CloseReason) {})

	closer.expect(t, ReasonSessionRevoked)
	assert.Equal(t, 0, registry.len())
}

func TestRegistryRevokeClosesBoundConnections(t *testing.T) {
	validator := newFakeValidator("s1", "s2")
	registry := newTestRegistry(t, validator, 10*testTick, testTick, 0)

	first := newFakeCloser()
	second := newFakeCloser()
	other := newFakeCloser()
	registry.add("s1", first)
	registry.add("s1", second)
	registry.add("s2", other)

	var reasons []CloseReason
	registry.revoke("s1", func(reason CloseReason) { reasons = append(reasons, reason) })

	first.expect(t, ReasonSessionRevoked)
	second.expect(t, ReasonSessionRevoked)
	other.expectNone(t)
	assert.Len(t, reasons, 2)
	assert.Equal(t, 1, registry.len())
}

func TestRegistryIdleTimeout(t *testing.T) {
	validator := newFakeValidator("s1")
	registry := newTestRegistry(t, validator, 100*testTick, 100*testTick, 2*testTick)
	closer := newFakeCloser()
	state := registry.add("s1", closer)

	registry.clock.advance(1)
	registry.markActivity(state)

	registry.clock.advance(2)
	registry.sweep(func(CloseReason) {})
	closer.expect(t, ReasonIdleTimeout)
}

func TestRegistryControlFrameResetsIdle(t *testing.T) {
	validator := newFakeValidator("s1")
	registry := newTestRegistry(t, validator, 100*testTick, 100*testTick, 2*testTick)
	closer := newFakeCloser()
	state := registry.add("s1", closer)

	registry.clock.advance(1)
	registry.markActivity(state)
	registry.clock.advance(1)
	registry.markActivity(state)
	registry.clock.advance(1)

	registry.sweep(func(CloseReason) {})
	closer.expectNone(t)
}

func TestRegistryExpiryPrecedesIdleAndRevocation(t *testing.T) {
	validator := newFakeValidator("s1")
	registry := newTestRegistry(t, validator, testTick, testTick, testTick)
	closer := newFakeCloser()
	registry.add("s1", closer)

	delete(validator.valid, "s1")
	registry.clock.advance(5)
	registry.sweep(func(CloseReason) {})

	closer.expect(t, ReasonSessionExpired)
}

func TestRegistryConcurrentSweepAndRevoke(t *testing.T) {
	validator := newFakeValidator()
	registry := newTestRegistry(t, validator, 10*testTick, testTick, 0)

	const sessions = 200
	closers := make([]*fakeCloser, sessions)
	for i := range sessions {
		id := id(i)
		validator.valid[id] = true
		closers[i] = newFakeCloser()
		registry.add(id, closers[i])
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			registry.clock.advance(1)
			registry.sweep(func(CloseReason) {})
		}
	}()

	for i := range sessions {
		registry.revoke(id(i), func(CloseReason) {})
	}
	<-done

	assert.Equal(t, 0, registry.len())

	for i, closer := range closers {
		select {
		case <-closer.reasons:
		default:
			t.Fatalf("connection %d was not closed", i)
		}
	}
}
