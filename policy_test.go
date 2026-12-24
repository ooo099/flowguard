package main

import (
	"google.golang.org/grpc/balancer"
	"testing"
)

func TestGate(t *testing.T) {
	good := sample{20, 0}
	bad := sample{20, 19}
	for _, w := range [][3]sample{{good, good, {3, 3}}, {bad, bad, bad}, {bad, bad, good}, {good, good, good}} {
		g := gate{Target: -1}
		for i := 0; i < 5; i++ {
			if g.step(w) != "" {
				t.Fatalf("unsafe decision on %v", w)
			}
		}
	}
	g := gate{Target: -1}
	g.step([3]sample{bad, good, good})
	w := [3]sample{good, good, bad}
	if g.step(w) != "" {
		t.Fatal("mixed candidates")
	}
	if g.step(w) == "" || g.Target != 2 {
		t.Fatal("missed fault")
	}
	for _, s := range []sample{good, {}, good, bad, good} {
		if g.step([3]sample{good, good, s}) != "" {
			t.Fatal("premature return")
		}
	}
	if g.step([3]sample{good, good, good}) == "" || g.Stage != 1 {
		t.Fatal("canary")
	}
	g.step([3]sample{good, good, good})
	if g.step([3]sample{good, good, good}) == "" || g.Target != -1 {
		t.Fatal("failed to restore")
	}
}
func TestScope(t *testing.T) {
	hosts := []host{{id: 0}, {id: 1}, {id: 2}}
	for _, mode := range []string{"node", "method"} {
		c := controller{mode: mode}
		c.guards[0].Target = 2
		c.guards[1].Target = -1
		for m := 0; m < 2; m++ {
			n := 0
			for i := 0; i < 1000; i++ {
				if c.choose(m, hosts).id == 2 {
					n++
				}
			}
			if mode == "node" || m == 0 {
				if n != 10 {
					t.Fatalf("probe count %d", n)
				}
			} else if n < 150 {
				t.Fatal("healthy method diverted")
			}
		}
		if c.choose(0, hosts[2:]).id != 2 {
			t.Fatal("blocked last replica")
		}
	}
}
func TestDone(t *testing.T) {
	c := &controller{mode: "p2c"}
	p := picker{c: c, ready: []host{{id: 1}}}
	r, err := p.Pick(balancer.PickInfo{FullMethodName: "/video.Catalog/GetStats"})
	if err != nil || c.live[1] != 1 {
		t.Fatal("missing inflight")
	}
	r.Done(balancer.DoneInfo{Err: balancer.ErrNoSubConnAvailable})
	if c.live[1] != 0 || c.win[1][1] != (sample{1, 1}) {
		t.Fatal("bad accounting")
	}
}
