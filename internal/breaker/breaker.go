package breaker

import (
	"sync"
	"time"
)

type State string

const (
	StateClosed   State = "CLOSED"
	StateOpen     State = "OPEN"
	StateHalfOpen State = "HALF_OPEN"
)

type EndpointStatus struct {
	EndpointID          int64     `json:"endpoint_id"`
	State               State     `json:"state"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	OpenedUntil         time.Time `json:"opened_until,omitempty"`
}

type entry struct {
	state               State
	consecutiveFailures int
	openedAt            time.Time
	halfOpenInFlight    bool
}

// Manager maintains isolated per-endpoint three-state circuit breakers (Closed -> Open -> Half-Open)
// to prevent one slow/failing downstream from causing Head-of-Line Blocking across the Worker Pool.
type Manager struct {
	mu               sync.Mutex
	entries          map[int64]*entry
	failureThreshold int
	openTimeout      time.Duration
	nowFn            func() time.Time
}

func NewManager(failureThreshold int, openTimeout time.Duration) *Manager {
	if failureThreshold <= 0 {
		failureThreshold = 5
	}
	if openTimeout <= 0 {
		openTimeout = 15 * time.Second
	}
	return &Manager{
		entries:          make(map[int64]*entry),
		failureThreshold: failureThreshold,
		openTimeout:      openTimeout,
		nowFn:            time.Now,
	}
}

func (m *Manager) getOrCreateLocked(endpointID int64) *entry {
	e, ok := m.entries[endpointID]
	if !ok {
		e = &entry{state: StateClosed}
		m.entries[endpointID] = e
	}
	return e
}

// Allow decides whether a delivery to endpointID may proceed right now.
func (m *Manager) Allow(endpointID int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	e := m.getOrCreateLocked(endpointID)
	now := m.nowFn()

	switch e.state {
	case StateClosed:
		return true
	case StateOpen:
		if now.Sub(e.openedAt) >= m.openTimeout {
			e.state = StateHalfOpen
			e.halfOpenInFlight = true
			return true
		}
		return false
	case StateHalfOpen:
		// Only allow 1 probe request at a time while half-open.
		if !e.halfOpenInFlight {
			e.halfOpenInFlight = true
			return true
		}
		return false
	default:
		return true
	}
}

func (m *Manager) RecordSuccess(endpointID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e := m.getOrCreateLocked(endpointID)
	e.state = StateClosed
	e.consecutiveFailures = 0
	e.halfOpenInFlight = false
}

func (m *Manager) RecordFailure(endpointID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e := m.getOrCreateLocked(endpointID)
	now := m.nowFn()

	if e.state == StateHalfOpen {
		e.state = StateOpen
		e.openedAt = now
		e.halfOpenInFlight = false
		e.consecutiveFailures++
		return
	}

	e.consecutiveFailures++
	if e.consecutiveFailures >= m.failureThreshold {
		e.state = StateOpen
		e.openedAt = now
		e.halfOpenInFlight = false
	}
}

func (m *Manager) Snapshot() []EndpointStatus {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.nowFn()
	out := make([]EndpointStatus, 0, len(m.entries))
	for id, e := range m.entries {
		st := EndpointStatus{
			EndpointID:          id,
			State:               e.state,
			ConsecutiveFailures: e.consecutiveFailures,
		}
		if e.state == StateOpen {
			until := e.openedAt.Add(m.openTimeout)
			if until.After(now) {
				st.OpenedUntil = until
			}
		}
		out = append(out, st)
	}
	return out
}
