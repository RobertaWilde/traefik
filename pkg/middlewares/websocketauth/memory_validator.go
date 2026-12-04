package websocketauth

import "sync"

// memoryValidator is the default SessionValidator.
// It is a process-local set of session identifiers that other components can revoke
// concurrently. Authentication at the handshake is normally delegated to an upstream auth
// middleware, so this store only needs to answer "still valid or revoked" during the message phase.
type memoryValidator struct {
	mu       sync.RWMutex
	sessions map[string]struct{}
}

func newMemoryValidator() *memoryValidator {
	return &memoryValidator{sessions: make(map[string]struct{})}
}

// admit records a session as valid. Re-admitting an unknown identifier models a renewal
// happening outside the connection lifecycle.
func (m *memoryValidator) admit(sessionID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.sessions[sessionID] = struct{}{}
}

// revoke removes the session so every guarded connection bound to it is closed on the next check.
func (m *memoryValidator) revoke(sessionID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.sessions, sessionID)
}

// Valid reports whether the session is still admitted.
func (m *memoryValidator) Valid(sessionID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	_, ok := m.sessions[sessionID]
	return ok
}

var _ SessionValidator = (*memoryValidator)(nil)
