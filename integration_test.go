package main

import (
	"google.golang.org/grpc/resolver"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

type fakeRegistry struct{ n int }

func (f *fakeRegistry) UpdateState(s resolver.State) { f.n++ }
func TestRegistry(t *testing.T) {
	r := new(fakeRegistry)
	a := make([]resolver.Address, 3)
	mask := 7
	for _, raw := range []string{"[0,1,2]", "[0,1]", "[1,0]", "[]", "[2,2]", "[9]", "{", "[2]"} {
		mask, _ = refresh(r, a, []byte(raw), mask)
	}
	if mask != 4 || r.n != 2 {
		t.Fatal(mask, r.n)
	}
}
func TestRollback(t *testing.T) {
	g := gate{Target: 2, Stage: 1}
	if !strings.HasPrefix(g.step([3]sample{{40, 0}, {30, 0}, {2, 1}}), "revert") || g.Stage != 0 {
		t.Fatal(g)
	}
	if !strings.HasPrefix(g.step([3]sample{{40, 17}, {30, 0}, {2, 1}}), "rollback") || g.Target != -1 {
		t.Fatal(g)
	}
}
func TestProm(t *testing.T) {
	c := &controller{}
	c.win[0][0] = sample{10, 1}
	c.tick(1)
	w := httptest.NewRecorder()
	c.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `fg_bad_total{method="GetMeta",replica="0"} 1`) {
		t.Fatal(w.Body.String())
	}
}
func TestRPC(t *testing.T) {
	if os.Getenv("FG_INTEGRATION") != "1" {
		t.Skip("enable local integration with FG_INTEGRATION=1")
	}
	d := run("method", "method", 500)
	if len(d.Windows) != 15 || len(d.Events) < 2 || d.Rows[4].N != 1000 {
		t.Fatal(d.Events)
	}
}
