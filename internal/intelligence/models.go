package intelligence

import (
	"container/heap"
	"sort"
)

// ---------------------------------------------------------------------------
// Space-Saving heavy hitters (Metwally et al., 2005)
//
// Tracks the approximate top-K keys of a stream in O(capacity) memory. Any
// key whose true count exceeds total/capacity is guaranteed to be tracked,
// and each estimate overcounts by at most Err.
// ---------------------------------------------------------------------------

type ssItem struct {
	key   string
	count float64
	err   float64
	idx   int
}

type ssHeap []*ssItem

func (h ssHeap) Len() int           { return len(h) }
func (h ssHeap) Less(i, j int) bool { return h[i].count < h[j].count }
func (h ssHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].idx = i; h[j].idx = j }
func (h *ssHeap) Push(x any)        { it := x.(*ssItem); it.idx = len(*h); *h = append(*h, it) }
func (h *ssHeap) Pop() any {
	old := *h
	it := old[len(old)-1]
	*h = old[:len(old)-1]
	return it
}

// SpaceSaving is a bounded top-K counter. Not safe for concurrent use.
type SpaceSaving struct {
	cap   int
	items map[string]*ssItem
	h     ssHeap
	total float64
}

func NewSpaceSaving(capacity int) *SpaceSaving {
	if capacity < 1 {
		capacity = 1
	}
	return &SpaceSaving{cap: capacity, items: make(map[string]*ssItem, capacity)}
}

func (s *SpaceSaving) Add(key string, w float64) {
	s.total += w
	if it, ok := s.items[key]; ok {
		it.count += w
		heap.Fix(&s.h, it.idx)
		return
	}
	if len(s.h) < s.cap {
		it := &ssItem{key: key, count: w}
		s.items[key] = it
		heap.Push(&s.h, it)
		return
	}
	min := s.h[0]
	delete(s.items, min.key)
	min.err = min.count
	min.count += w
	min.key = key
	s.items[key] = min
	heap.Fix(&s.h, 0)
}

// Counted is a key and its estimated count.
type Counted struct {
	Key   string
	Count float64
	Err   float64
}

// Top returns up to n entries by descending estimated count.
func (s *SpaceSaving) Top(n int) []Counted {
	out := make([]Counted, 0, len(s.h))
	for _, it := range s.h {
		out = append(out, Counted{Key: it.key, Count: it.count, Err: it.err})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count == out[j].Count {
			return out[i].Key < out[j].Key
		}
		return out[i].Count > out[j].Count
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

func (s *SpaceSaving) Total() float64 { return s.total }

func (s *SpaceSaving) Reset() {
	s.items = make(map[string]*ssItem, s.cap)
	s.h = s.h[:0]
	s.total = 0
}

// ---------------------------------------------------------------------------
// Holt's linear trend (double exponential smoothing)
// ---------------------------------------------------------------------------

// Holt forecasts a series with level and trend components. It is cheap
// (two multiplies per observation) and reacts to ramps that a plain moving
// average lags behind — which is what makes hot-key and load prediction
// "predictive" rather than reactive.
type Holt struct {
	Alpha, Beta  float64
	level, trend float64
	n            int
}

func NewHolt(alpha, beta float64) *Holt { return &Holt{Alpha: alpha, Beta: beta} }

func (h *Holt) Update(x float64) {
	switch h.n {
	case 0:
		h.level = x
	case 1:
		h.trend = x - h.level
		h.level = x
	default:
		prev := h.level
		h.level = h.Alpha*x + (1-h.Alpha)*(h.level+h.trend)
		h.trend = h.Beta*(h.level-prev) + (1-h.Beta)*h.trend
	}
	h.n++
}

// Forecast predicts the value steps observations ahead (never negative).
func (h *Holt) Forecast(steps float64) float64 {
	if h.n == 0 {
		return 0
	}
	f := h.level + steps*h.trend
	if f < 0 {
		return 0
	}
	return f
}

func (h *Holt) Level() float64 { return h.level }
func (h *Holt) Trend() float64 { return h.trend }
func (h *Holt) N() int         { return h.n }

// ---------------------------------------------------------------------------
// First-order Markov successor model (for predictive prewarming)
// ---------------------------------------------------------------------------

type successors struct {
	total float64
	next  map[string]float64
}

// Markov learns P(next key | current key) from observed access pairs with
// bounded memory: at most maxStates source keys and maxSucc successors each.
type Markov struct {
	maxStates, maxSucc int
	states             map[string]*successors
}

func NewMarkov(maxStates, maxSucc int) *Markov {
	return &Markov{maxStates: maxStates, maxSucc: maxSucc, states: make(map[string]*successors)}
}

func (m *Markov) Observe(from, to string) {
	if from == "" || to == "" || from == to {
		return
	}
	s, ok := m.states[from]
	if !ok {
		if len(m.states) >= m.maxStates {
			for k := range m.states { // drop an arbitrary state (random map order)
				delete(m.states, k)
				break
			}
		}
		s = &successors{next: make(map[string]float64, 2)}
		m.states[from] = s
	}
	s.total++
	if _, ok := s.next[to]; !ok && len(s.next) >= m.maxSucc {
		// replace the weakest successor
		minK, minV := "", 0.0
		for k, v := range s.next {
			if minK == "" || v < minV {
				minK, minV = k, v
			}
		}
		delete(s.next, minK)
	}
	s.next[to]++
}

// Predict returns successors of key with confidence >= minConf, requiring at
// least minSupport observations of key.
func (m *Markov) Predict(key string, minConf, minSupport float64) []string {
	s, ok := m.states[key]
	if !ok || s.total < minSupport {
		return nil
	}
	var out []string
	for k, v := range s.next {
		if v/s.total >= minConf {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// Decay halves all counts so the model adapts to changing patterns.
func (m *Markov) Decay() {
	for k, s := range m.states {
		s.total /= 2
		for n, v := range s.next {
			if v/2 < 0.5 {
				delete(s.next, n)
			} else {
				s.next[n] = v / 2
			}
		}
		if len(s.next) == 0 {
			delete(m.states, k)
		}
	}
}

func (m *Markov) Len() int { return len(m.states) }
