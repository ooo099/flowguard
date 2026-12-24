package main

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

const threshold = 40 * time.Millisecond

var methods = [2]string{"GetMeta", "GetStats"}

type sample struct{ Total, Bad int }
type gate struct{ Target, Streak, Stage, Age int } // Target = -1 indicates no diversion.

// A fixed three-replica experiment. Decisions depend only on completed calls.
// Two bad windows to divert. During diversion, require healthy probes before restoration.
func (g *gate) step(w [3]sample) string {
	if g.Target >= 0 {
		g.Age++
		s := w[g.Target]
		if g.Age >= 30 || peersBad(w, g.Target) {
			old := g.Target
			*g = gate{Target: -1}
			return fmt.Sprintf("rollback #%d", old)
		}
		if s.Total == 0 {
			g.Streak = 0
			return ""
		}
		if s.Bad > 0 {
			g.Streak = 0
			if g.Stage > 0 {
				g.Stage = 0
				return fmt.Sprintf("revert #%d 1%%", g.Target)
			}
			return ""
		}
		g.Streak++
		if g.Streak >= 2 {
			g.Streak = 0
			if g.Stage == 0 {
				g.Stage = 1
				return fmt.Sprintf("canary #%d 10%%", g.Target)
			}
			old := g.Target
			*g = gate{Target: -1}
			return fmt.Sprintf("restore #%d", old)
		}
		return ""
	}
	candidate := -1
	for i, s := range w {
		if s.Total < 4 {
			g.Streak = 0
			return ""
		}
		if s.Bad*2 >= s.Total && candidate < 0 {
			candidate = i
			continue
		}
		if s.Bad*10 > s.Total {
			g.Streak = 0
			return ""
		} // require two healthy peers
	}
	if candidate < 0 {
		g.Streak = 0
		return ""
	}
	// Encode the candidate in the pending vote so different replicas cannot combine votes.
	if g.Streak == candidate+1 {
		g.Target = candidate
		g.Streak = 0
		return fmt.Sprintf("divert #%d", candidate)
	}
	g.Streak = candidate + 1
	return ""
}

func peersBad(w [3]sample, target int) bool {
	for i, s := range w {
		if i != target && s.Total >= 4 && s.Bad*4 > s.Total {
			return true
		}
	}
	return false
}

type event struct {
	Second         int
	Method, Action string
	Counts         [3]sample
}
type controller struct {
	mu      sync.Mutex
	mode    string
	index   map[string]int
	live    [3]int
	win     [2][3]sample
	guards  [2]gate
	calls   [2]int
	rr      int
	events  []event
	history [][2][3]sample
	delay   [3]float64
	rng     *rand.Rand
	updates int
}

func (c *controller) tick(second int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mode == "node" || c.mode == "method" {
		for m, w := range c.win {
			if a := c.guards[m].step(w); a != "" {
				c.events = append(c.events, event{second, methods[m], a, w})
			}
		}
	}
	c.history = append(c.history, c.win)
	c.win = [2][3]sample{}
}

type host struct {
	id   int
	conn balancer.SubConn
}
type picker struct {
	c     *controller
	ready []host
}

func (c *controller) Build(info base.PickerBuildInfo) balancer.Picker {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updates++
	p := &picker{c: c}
	for sc, desc := range info.ReadySCs {
		if id, ok := c.index[desc.Address.Addr]; ok {
			p.ready = append(p.ready, host{id, sc})
		}
	}
	sort.Slice(p.ready, func(i, j int) bool { return p.ready[i].id < p.ready[j].id })
	return p
}
func (c *controller) choose(m int, ready []host) host {
	if c.mode == "rr" {
		h := ready[c.rr%len(ready)]
		c.rr++
		return h
	}
	g := c.guards[m]
	target := g.Target
	if c.mode == "node" && target < 0 {
		g = c.guards[1-m]
		target = g.Target
	}
	// Never suppress a replica if the experiment no longer has both healthy alternatives.
	if target >= 0 && len(ready) == 3 {
		c.calls[m]++
		interval := 100
		if g.Stage > 0 {
			interval = 10
		}
		if c.calls[m]%interval == 0 {
			return ready[target]
		}
		var pair [2]host
		j := 0
		for _, h := range ready {
			if h.id != target {
				pair[j] = h
				j++
			}
		}
		ready = pair[:]
	}
	if len(ready) == 1 {
		return ready[0]
	}
	draw := rand.Intn
	if c.rng != nil {
		draw = c.rng.Intn
	}
	i := draw(len(ready))
	j := (i + 1 + draw(len(ready)-1)) % len(ready)
	a, b := ready[i], ready[j]
	if c.mode == "ewma" {
		score := func(h host) float64 {
			d := c.delay[h.id]
			if d == 0 {
				d = 5
			}
			return d * float64(1+c.live[h.id])
		}
		c.calls[m]++
		if c.calls[m]%50 != 0 && score(b) < score(a) {
			return b
		}
		return a
	}
	if c.live[b.id] < c.live[a.id] {
		return b
	}
	return a
}
func (p *picker) Pick(info balancer.PickInfo) (balancer.PickResult, error) {
	if len(p.ready) == 0 {
		return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
	}
	m := 0
	if info.FullMethodName == "/video.Catalog/GetStats" {
		m = 1
	}
	c := p.c
	c.mu.Lock()
	h := c.choose(m, p.ready)
	c.live[h.id]++
	c.mu.Unlock()
	start := time.Now()
	return balancer.PickResult{SubConn: h.conn, Done: func(d balancer.DoneInfo) {
		elapsed := time.Since(start)
		c.mu.Lock()
		defer c.mu.Unlock()
		c.live[h.id]--
		cost := float64(elapsed) / 1e6
		if d.Err != nil {
			cost = 250
		}
		c.delay[h.id] = 0.8*c.delay[h.id] + 0.2*cost
		s := &c.win[m][h.id]
		s.Total++
		if elapsed > threshold || d.Err != nil {
			s.Bad++
		}
	}}, nil
}
