// Package watchparty coordinates independent players in an explicitly opened,
// temporary session. It has no dependency on library, pairing or user data.
package watchparty

import (
	"math"
	"time"
)

// Binding describes a locally confirmed cut and part. Unknown numbers never match.
type Binding struct {
	Timeline, Segment uint32
	Follow            bool
}

// matches requires positive confirmation of both the cut and the segment.
func (b Binding) matches(other Binding) bool {
	return b.Timeline != 0 && b.Segment != 0 && b.Timeline == other.Timeline && b.Segment == other.Segment
}

// Sample records the initiating player's media position and rate at publication.
type Sample struct {
	Position time.Duration
	Rate     float64
}

// valid bounds samples to finite media times and playback speeds.
func (s Sample) valid() bool {
	return s.Position >= 0 && s.Position <= 7*24*time.Hour && s.Rate > 0 && s.Rate <= 16
}

// Clock maps remote elapsed time to the receiver's monotonic time base.
// Keep one clock per session and reset it after a transport interruption.
type Clock struct {
	measured     bool
	best, offset time.Duration
}

// Observe records the midpoint estimate from the shortest valid round trip.
func (c *Clock) Observe(sent, received, remote time.Duration) {
	rtt := received - sent
	if sent < 0 || remote < 0 || rtt < 0 || rtt > 3*time.Second || c.measured && rtt > c.best {
		return
	}
	c.measured, c.best, c.offset = true, rtt, remote-(sent+rtt/2)
}

// Project advances a recent, playing reference sample to local elapsed time.
// Returns false for stale, invalid or unsynchronized measurements.
func (c Clock) Project(sample Sample, sampled, now time.Duration) (time.Duration, bool) {
	age := now + c.offset - sampled
	if !c.measured || !sample.valid() || age < -c.best || age > 10*time.Second {
		return 0, false
	}
	return sample.Position + time.Duration(float64(max(0, age))*sample.Rate), true
}

// Drift tracks sustained error for one local player. It never changes position.
type Drift struct {
	direction    int
	since, until time.Time
}

// Adjust returns the desired rate and whether to offer manual alignment.
// Pass nil when there is no current compatible reference, including on disconnect.
// Always supply the user's base rate, not a previously adjusted rate.
func (d *Drift) Adjust(now time.Time, local Sample, reference *time.Duration, supportsRate bool) (float64, bool) {
	if reference == nil || !local.valid() {
		*d = Drift{}
		return local.Rate, false
	}
	delta := *reference - local.Position
	distance := math.Abs(delta.Seconds())
	if distance < 0.25 || distance > 3 || !supportsRate {
		*d = Drift{}
		return local.Rate, distance >= 0.25
	}
	direction := 1
	if delta < 0 {
		direction = -1
	}
	if d.direction != direction || now.Before(d.since) || !d.until.IsZero() && !now.Before(d.until) {
		*d = Drift{direction: direction, since: now}
	}
	if now.Sub(d.since) < time.Second {
		return local.Rate, false
	}
	if d.until.IsZero() {
		d.until = now.Add(4 * time.Second)
	}
	return local.Rate * (1 + 0.03*float64(direction)), false
}
