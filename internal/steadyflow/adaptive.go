// Author: kevingeorge
package steadyflow

import (
	"sync"
	"time"
)

// AdaptiveController dynamically tightens SteadyFlow rate limits for keys
// (IPs or account IDs) experiencing fraud REVIEW/BLOCK spikes.
type AdaptiveController struct {
	mu             sync.Mutex
	window         time.Duration
	spikeThreshold int
	throttleFactor float64 // e.g. 0.25 reduces capacity to 25%
	cooldown       time.Duration
	now            func() time.Time

	events      map[string][]time.Time
	throttledTo map[string]time.Time
}

// NewAdaptiveController creates an AdaptiveController. Defaults: 5-minute
// window, 3 fraud signals trigger throttling to 20% capacity for 2 minutes.
func NewAdaptiveController(window time.Duration, spikeThreshold int, throttleFactor float64, cooldown time.Duration) *AdaptiveController {
	if window <= 0 {
		window = 5 * time.Minute
	}
	if spikeThreshold <= 0 {
		spikeThreshold = 3
	}
	if throttleFactor <= 0 || throttleFactor >= 1 {
		throttleFactor = 0.20
	}
	if cooldown <= 0 {
		cooldown = 2 * time.Minute
	}
	return &AdaptiveController{
		window:         window,
		spikeThreshold: spikeThreshold,
		throttleFactor: throttleFactor,
		cooldown:       cooldown,
		now:            time.Now,
		events:         make(map[string][]time.Time),
		throttledTo:    make(map[string]time.Time),
	}
}

func (a *AdaptiveController) SetClock(now func() time.Time) {
	if now != nil {
		a.now = now
	}
}

// RecordFraudSignal records a fraud REVIEW or BLOCK event for key. If spikes
// reach spikeThreshold within window, key is placed into adaptive throttle mode.
func (a *AdaptiveController) RecordFraudSignal(key string) bool {
	if key == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	now := a.now()
	cutoff := now.Add(-a.window)
	list := a.events[key]
	pruned := list[:0]
	for _, ts := range list {
		if ts.After(cutoff) {
			pruned = append(pruned, ts)
		}
	}
	pruned = append(pruned, now)
	a.events[key] = pruned

	if len(pruned) >= a.spikeThreshold {
		a.throttledTo[key] = now.Add(a.cooldown)
		return true
	}
	return false
}

// IsThrottled reports whether key is currently under adaptive tightening.
func (a *AdaptiveController) IsThrottled(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	until, ok := a.throttledTo[key]
	if !ok {
		return false
	}
	if !a.now().Before(until) {
		delete(a.throttledTo, key)
		return false
	}
	return true
}

// AdjustRule returns a tightened Rule when key is throttled, or base unchanged.
func (a *AdaptiveController) AdjustRule(key string, base Rule) Rule {
	if a == nil || !a.IsThrottled(key) {
		return base
	}
	adj := base
	adj.Capacity = max(int64(float64(base.Capacity)*a.throttleFactor), 1)
	if base.RefillRate > 0 {
		adj.RefillRate = base.RefillRate * a.throttleFactor
		if adj.RefillRate < 0.1 {
			adj.RefillRate = 0.1
		}
	}
	return adj
}
