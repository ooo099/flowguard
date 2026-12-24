// Run only on loopback. This demo uses synthetic unary operations, not production traffic.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"math"
	"math/rand"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	warm     = 2
	endFault = 9
	finish   = 15
)

type backend struct {
	id       int
	scenario string
	fault    *atomic.Bool
	slots    chan struct{}
}

func (b *backend) start() (string, func()) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	s := grpc.NewServer()
	desc := grpc.ServiceDesc{ServiceName: "video.Catalog", HandlerType: (*interface{})(nil)}
	for m, name := range methods {
		desc.Methods = append(desc.Methods, grpc.MethodDesc{MethodName: name, Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			if err := dec(&emptypb.Empty{}); err != nil {
				return nil, err
			}
			if b.slots != nil {
				select {
				case b.slots <- struct{}{}:
					defer func() { <-b.slots }()
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			delay := 5 * time.Millisecond
			if b.fault.Load() && b.id == 2 && b.scenario == "error" && m == 0 {
				return nil, status.Error(codes.Unavailable, "injected failure")
			}
			if b.fault.Load() && (b.scenario == "shared" || b.id == 2 && (b.scenario == "node" || b.scenario == "method" && m == 0)) {
				delay += 85 * time.Millisecond
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
				return wrapperspb.Int32(int32(b.id)), nil
			}
		}})
	}
	s.RegisterService(&desc, b)
	go s.Serve(l)
	return l.Addr().String(), s.Stop
}

type observation struct {
	method, id int
	latency    time.Duration
	phase      string
}
type row struct {
	Phase, Method       string
	N, Errors, Over40ms int
	P99ms, BadPct       float64
	OKByReplica         [3]int
}
type report struct {
	Scenario, Policy string
	QPS              int
	Events           []event
	Rows             []row
	Seed             int64
	Windows          [][2][3]sample
	PickerUpdates    int
	Capacity         int
	ElapsedMs        int64
}

func summarize(obs []observation) []row {
	var out []row
	for _, phase := range []string{"warm", "onset", "steady", "recovery", "restored"} {
		for m, name := range methods {
			r := row{Phase: phase, Method: name}
			var lat []float64
			for _, o := range obs {
				if o.phase != phase || o.method != m {
					continue
				}
				r.N++
				if o.id < 0 {
					r.Errors++
					continue
				}
				r.OKByReplica[o.id]++
				if o.latency > threshold {
					r.Over40ms++
				}
				lat = append(lat, float64(o.latency)/1e6)
			}
			sort.Float64s(lat)
			if len(lat) > 0 {
				r.P99ms = math.Round(lat[(99*len(lat)-1)/100]*100) / 100
			}
			if r.N > 0 {
				r.BadPct = math.Round(10000*float64(r.Over40ms+r.Errors)/float64(r.N)) / 100
			}
			out = append(out, r)
		}
	}
	return out
}
func run(mode, scenario string, qps int) report {
	var fault atomic.Bool
	c := &controller{mode: mode, index: map[string]int{}, rng: rand.New(rand.NewSource(*seed))}
	for m := range c.guards {
		c.guards[m].Target = -1
	}
	var addrs []resolver.Address
	for i := 0; i < 3; i++ {
		b := backend{id: i, scenario: scenario, fault: &fault}
		if *capacity > 0 {
			b.slots = make(chan struct{}, *capacity)
		}
		addr, stop := b.start()
		defer stop()
		c.index[addr] = i
		addrs = append(addrs, resolver.Address{Addr: addr})
	}
	r := manual.NewBuilderWithScheme("lab")
	r.InitialState(resolver.State{Addresses: addrs})
	mask := 7
	name := "lab_" + mode
	balancer.Register(base.NewBalancerBuilder(name, c, base.Config{}))
	cc, err := grpc.NewClient("lab:///catalog", grpc.WithResolvers(r), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithDefaultServiceConfig(fmt.Sprintf(`{"loadBalancingConfig":[{"%s":{}}]}`, name)))
	if err != nil {
		panic(err)
	}
	defer cc.Close()
	cc.Connect()
	stopMetrics := expose(c)
	defer stopMetrics()
	// Precompute identical, shuffled 50/50 workloads per second for all policies.
	plan := workload(qps)
	obs := make([]observation, len(plan))
	var wg sync.WaitGroup
	start := time.Now()
	for i, m := range plan {
		time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(qps))))
		sec := i / qps
		if i%qps == 0 {
			if sec > 0 {
				c.tick(sec)
			}
			fault.Store(sec >= warm && sec < endFault)
			if *membership != "" {
				mask = poll(r, addrs, mask)
			}
			if scenario == "churn" && sec == warm {
				r.UpdateState(resolver.State{Addresses: addrs[:2]})
			}
			if scenario == "churn" && sec == endFault {
				r.UpdateState(resolver.State{Addresses: addrs})
			}
		}
		phase := "warm"
		switch {
		case sec >= 14:
			phase = "restored"
		case sec >= endFault:
			phase = "recovery"
		case sec >= 5:
			phase = "steady"
		case sec >= warm:
			phase = "onset"
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			defer cancel()
			reply := new(wrapperspb.Int32Value)
			t := time.Now()
			err := cc.Invoke(ctx, "/video.Catalog/"+methods[m], &emptypb.Empty{}, reply)
			id := int(reply.Value)
			if err != nil {
				id = -1
			}
			obs[i] = observation{m, id, time.Since(t), phase}
		}()
	}
	wg.Wait()
	c.tick(finish)
	c.mu.Lock()
	defer c.mu.Unlock()
	return report{scenario, mode, qps, c.events, summarize(obs), *seed, c.history, c.updates, *capacity, time.Since(start).Milliseconds()}
}

var seed = flag.Int64("seed", 42, "workload seed")
var capacity = flag.Int("slots", 0, "concurrent requests per replica, 0 unlimited")

func main() {
	scenario := flag.String("scenario", "method", "method | node | shared | healthy | error | churn")
	policy := flag.String("policy", "all", "all | rr | p2c | ewma | node | method")
	qps := flag.Int("qps", 500, "even number, 2..2000")
	flag.Parse()
	if (*membership != "" && *scenario == "churn") || *capacity < 0 || *capacity > 10000 || *qps < 2 || *qps > 2000 || *qps%2 != 0 || !valid(*scenario, "method", "node", "shared", "healthy", "error", "churn") || !valid(*policy, "all", "rr", "p2c", "ewma", "node", "method") {
		flag.Usage()
		os.Exit(2)
	}
	var reports []report
	for _, p := range []string{"rr", "p2c", "ewma", "node", "method"} {
		if *policy != "all" && *policy != p {
			continue
		}
		fmt.Fprintln(os.Stderr, "running", *scenario, p)
		rep := run(p, *scenario, *qps)
		reports = append(reports, rep)
		for _, e := range rep.Events {
			fmt.Fprintln(os.Stderr, e.Second, e.Method, e.Action)
		}
		for _, r := range rep.Rows {
			if r.Phase == "steady" {
				fmt.Fprintf(os.Stderr, "%s P99 %.2f ms   bad %.2f%%   OK %v\n", r.Method, r.P99ms, r.BadPct, r.OKByReplica)
			}
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(reports); err != nil {
		panic(err)
	}
}
func valid(v string, opts ...string) bool {
	for _, s := range opts {
		if s == v {
			return true
		}
	}
	return false
}
