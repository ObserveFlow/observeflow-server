package otlp

import (
	"sync"
	"time"
)

// Deltas turns cumulative OTLP series (counters that only grow, and
// histograms) into increases between points, which is what charts and rates
// need. It remembers each series' last point in memory: after a restart the
// first point of an old series only sets the baseline, and a series whose
// start time is recent counts in full.
//
// With several ObserveFlow instances behind a load balancer, one series must
// keep reaching the same instance (OTLP exporters keep their connection, so
// gRPC does this; plain HTTP load balancing may not).
type Deltas struct {
	mu      sync.Mutex
	last    map[string]cumulative
	max     int
	fresh   time.Duration
	stale   time.Duration
	sweepAt time.Time
}

type cumulative struct {
	start time.Time
	value float64
	count uint64
	seen  time.Time
}

// NewDeltas tracks at most max series.
func NewDeltas(max int) *Deltas {
	return &Deltas{last: map[string]cumulative{}, max: max, fresh: 10 * time.Minute, stale: time.Hour}
}

// Next records a cumulative point and returns the increase since the
// series' previous point. ok is false when there is nothing to report yet
// (the first point of a series that started long ago).
func (d *Deltas) Next(key string, start, at time.Time, value float64, count uint64, now time.Time) (dv float64, dc uint64, ok bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	prev, known := d.last[key]
	d.last[key] = cumulative{start: start, value: value, count: count, seen: now}
	if len(d.last) > d.max || now.After(d.sweepAt) {
		d.sweep(now)
	}
	switch {
	case known && prev.start.Equal(start) && value >= prev.value && count >= prev.count:
		return value - prev.value, count - prev.count, true
	case known:
		// The series restarted (new start time, or it went down): everything
		// since the new start is the increase.
		return value, count, true
	case !start.IsZero() && at.Sub(start) <= d.fresh:
		return value, count, true
	default:
		return 0, 0, false
	}
}

// sweep drops series not seen for a while, and half of the rest when there
// are still too many.
func (d *Deltas) sweep(now time.Time) {
	d.sweepAt = now.Add(d.stale / 4)
	for k, c := range d.last {
		if now.Sub(c.seen) > d.stale {
			delete(d.last, k)
		}
	}
	for k := range d.last {
		if len(d.last) <= d.max/2 {
			break
		}
		delete(d.last, k)
	}
}
