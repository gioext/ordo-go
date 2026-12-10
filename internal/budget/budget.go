package budget

import "sync"

type targetKey struct {
	scope string
	key   string
}

// Tracker tracks cumulative attempts per (scope, target key) across a workflow run
// so retries and supplementary exploration rounds honor the same per-target ceiling.
type Tracker struct {
	mu   sync.Mutex
	used map[targetKey]int
}

// New creates an empty attempt budget Tracker.
func New() *Tracker {
	return &Tracker{
		used: make(map[targetKey]int),
	}
}

// TryConsume increments the attempt count for (scope, key) if under maxAttempts.
// It returns the 1-based attempt number and true if permitted, or (used, false) when exhausted.
func (t *Tracker) TryConsume(scope, key string, maxAttempts int) (int, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tk := targetKey{scope: scope, key: key}
	cur := t.used[tk]
	if cur >= maxAttempts {
		return cur, false
	}
	cur++
	t.used[tk] = cur
	return cur, true
}

// Count returns the number of attempts consumed so far for (scope, key).
func (t *Tracker) Count(scope, key string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.used[targetKey{scope: scope, key: key}]
}
