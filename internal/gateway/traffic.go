package gateway

import (
	"sync"
	"time"
)

// traffic counts S3 bytes in 2-second slots for the last two minutes, as
// they flow. The console draws its chart from this, so the chart is full
// the moment the page opens and a long upload shows up while it runs,
// not as one spike when it ends.
const (
	slotLen   = 2 * time.Second
	slotCount = 61 // 60 complete slots, plus the one filling now
)

type traffic struct {
	mu    sync.Mutex
	slots [slotCount]slot
}

type slot struct {
	id      int64 // time since the Unix epoch, in slots
	in, out int64
}

// TrafficSample is the average speed over one slot, in bytes per second.
type TrafficSample struct {
	In  float64 `json:"in"`
	Out float64 `json:"out"`
}

func slotID(t time.Time) int64 { return t.UnixNano() / int64(slotLen) }

func (t *traffic) add(in, out int64) {
	if in == 0 && out == 0 {
		return
	}
	id := slotID(time.Now())
	t.mu.Lock()
	s := &t.slots[id%slotCount]
	if s.id != id {
		*s = slot{id: id}
	}
	s.in += in
	s.out += out
	t.mu.Unlock()
}

// recent returns the last 60 slots, oldest first. The newest is the slot
// still filling, measured over the time it has run so far (at least a
// second, so a few early bytes don't read as a burst), which keeps the
// chart live instead of up to 2 seconds behind.
func (t *traffic) recent(now time.Time) []TrafficSample {
	cur := slotID(now)
	full := slotLen.Seconds()
	partial := max(time.Duration(now.UnixNano()-cur*int64(slotLen)).Seconds(), 1)
	out := make([]TrafficSample, 0, slotCount-1)
	t.mu.Lock()
	defer t.mu.Unlock()
	for id := cur - (slotCount - 2); id <= cur; id++ {
		secs := full
		if id == cur {
			secs = partial
		}
		var smp TrafficSample
		if s := t.slots[id%slotCount]; s.id == id {
			smp = TrafficSample{In: float64(s.in) / secs, Out: float64(s.out) / secs}
		}
		out = append(out, smp)
	}
	return out
}
