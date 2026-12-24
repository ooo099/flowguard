package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"time"
)

var listen = flag.String("metrics", "", "optional Prometheus listen address, e.g. 127.0.0.1:9095")

func (c *controller) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	c.mu.Lock()
	var sums [2][3]sample
	for _, win := range c.history {
		for m, a := range win {
			for i, s := range a {
				sums[m][i].Total += s.Total
				sums[m][i].Bad += s.Bad
			}
		}
	}
	guards, live := c.guards, c.live
	c.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for i, n := range live {
		fmt.Fprintf(w, "fg_inflight{replica=\"%d\"} %d\n", i, n)
	}
	for m, a := range sums {
		fmt.Fprintf(w, "fg_guard_target{method=%q} %d\n", methods[m], guards[m].Target)
		for i, s := range a {
			fmt.Fprintf(w, "fg_completed_total{method=%q,replica=\"%d\"} %d\nfg_bad_total{method=%q,replica=\"%d\"} %d\n", methods[m], i, s.Total, methods[m], i, s.Bad)
		}
	}
}
func expose(c *controller) func() {
	if *listen == "" {
		return func() {}
	}
	l, e := net.Listen("tcp", *listen)
	if e != nil {
		panic(e)
	}
	s := http.Server{Handler: c, ReadHeaderTimeout: 3 * time.Second}
	go s.Serve(l)
	return func() { s.Close() }
}
