package websocketauth

import (
	"sync"
	"time"
)

// SessionValidator checks whether a session is currently valid.
// Implementations must be safe for concurrent use.
type SessionValidator interface {
	// Valid reports whether the session identified by sessionID is valid.
	Valid(sessionID string) bool
}

// closer is the part of a guarded WebSocket connection the registry needs to terminate it.
type closer interface {
	closeWith(reason CloseReason)
}

// sessionState is the per-connection record mandated by the middleware:
// the session identifier, the tick at which the session expires (its remaining validity),
// and the tick of the last validation (revalidation or inbound frame).
type sessionState struct {
	sessionID string

	// expiryTick is the logical tick after which the session is considered expired.
	expiryTick int64
	// lastCheckTick is the logical tick of the last successful validation.
	lastCheckTick int64
	// lastFrameTick is the logical tick of the last inbound frame, used for the idle timeout.
	lastFrameTick int64

	conn closer
}

// registry tracks every guarded WebSocket connection of a middleware instance.
// It is the single owner of the session records and the logical clock, so that both
// message-driven checks and the periodic sweep reason with the same tick values.
type registry struct {
	clock *logicalClock

	ttlTicks        int64
	revalidateTicks int64
	idleTicks       int64

	mu     sync.Mutex
	states map[*sessionState]struct{}

	validator SessionValidator
}

func newRegistry(validator SessionValidator, ttl, revalidation, idle, tickInterval time.Duration) *registry {
	return &registry{
		clock:           &logicalClock{},
		ttlTicks:        ticks(ttl, tickInterval),
		revalidateTicks: ticks(revalidation, tickInterval),
		idleTicks:       ticks(idle, tickInterval),
		states:          make(map[*sessionState]struct{}),
		validator:       validator,
	}
}

// defaultSweepInterval is the period of both the logical clock and the validation sweep.
const defaultSweepInterval = 100 * time.Millisecond

// runWithInterval starts the clock and the sweep with an explicit period.
func (r *registry) runWithInterval(stop <-chan struct{}, interval time.Duration, onClose func(reason CloseReason)) {
	go r.clock.start(interval, stop)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			r.sweep(onClose)
		}
	}
}

// sweep validates every connection once and closes the ones that are no longer authenticated.
// It only reads the state map under the lock and performs validator calls and connection
// closures outside of it, so the cost under 10k connections stays linear and lock-free on I/O.
func (r *registry) sweep(onClose func(reason CloseReason)) {
	now := r.clock.now()

	r.mu.Lock()
	states := make([]*sessionState, 0, len(r.states))
	for state := range r.states {
		states = append(states, state)
	}
	r.mu.Unlock()

	for _, state := range states {
		reason := r.classify(state, now)
		if reason == "" {
			continue
		}

		r.remove(state)
		onClose(reason)
		state.conn.closeWith(reason)
	}
}

// classify returns the close reason for a state at the given tick, or an empty string when it is still valid.
func (r *registry) classify(state *sessionState, now int64) CloseReason {
	r.mu.Lock()
	expired := now >= state.expiryTick
	idle := r.idleTicks > 0 && now-state.lastFrameTick >= r.idleTicks
	due := now-state.lastCheckTick >= r.revalidateTicks
	sessionID := state.sessionID
	r.mu.Unlock()

	switch {
	case expired:
		return ReasonSessionExpired
	case idle:
		return ReasonIdleTimeout
	case due && !r.validator.Valid(sessionID):
		return ReasonSessionRevoked
	default:
		return ""
	}
}

// add registers a freshly validated connection and returns its state.
func (r *registry) add(sessionID string, conn closer) *sessionState {
	now := r.clock.now()
	state := &sessionState{
		sessionID:     sessionID,
		expiryTick:    now + r.ttlTicks,
		lastCheckTick: now,
		lastFrameTick: now,
		conn:          conn,
	}

	r.mu.Lock()
	r.states[state] = struct{}{}
	r.mu.Unlock()

	return state
}

// remove unregisters a connection. It is safe to call repeatedly.
func (r *registry) remove(state *sessionState) {
	r.mu.Lock()
	delete(r.states, state)
	r.mu.Unlock()
}

// check runs the message-phase validation for an inbound frame. It returns the close reason
// when the connection must be terminated, and otherwise refreshes the session records.
func (r *registry) check(state *sessionState) CloseReason {
	now := r.clock.now()

	r.mu.Lock()
	if now >= state.expiryTick {
		r.mu.Unlock()
		return ReasonSessionExpired
	}

	due := now-state.lastCheckTick >= r.revalidateTicks
	sessionID := state.sessionID
	r.mu.Unlock()

	if due && !r.validator.Valid(sessionID) {
		return ReasonSessionRevoked
	}

	r.touch(state, now, due)

	return ""
}

// touch records an inbound data frame. The validity window is only renewed when the external
// validator was actually consulted (revalidated), so a frame arriving after the expiry tick
// cannot resurrect an expired session: check rejects it before this method runs.
func (r *registry) touch(state *sessionState, now int64, revalidated bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	state.lastFrameTick = now

	if revalidated {
		state.lastCheckTick = now
		state.expiryTick = now + r.ttlTicks
	}
}

// markActivity records an inbound control frame without revalidating the session.
// Control frames keep the connection alive against the idle timeout but, carrying no
// application message, they do not count as a message-phase authentication check.
func (r *registry) markActivity(state *sessionState) {
	r.mu.Lock()
	defer r.mu.Unlock()

	state.lastFrameTick = r.clock.now()
}

// revoke closes every connection bound to sessionID, modelling a concurrent session revocation.
func (r *registry) revoke(sessionID string, onClose func(reason CloseReason)) {
	var victims []*sessionState

	r.mu.Lock()
	for state := range r.states {
		if state.sessionID == sessionID {
			victims = append(victims, state)
		}
	}
	r.mu.Unlock()

	for _, state := range victims {
		r.remove(state)
		onClose(ReasonSessionRevoked)
		state.conn.closeWith(ReasonSessionRevoked)
	}
}

// len reports the number of registered connections. It is used by tests and benchmarks.
func (r *registry) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return len(r.states)
}
