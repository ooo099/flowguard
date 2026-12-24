package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"google.golang.org/grpc/resolver"
	"os"
)

var membership = flag.String("members", "", "JSON membership file for local discovery, e.g. [0,1,2]")

type publisher interface{ UpdateState(resolver.State) }

// The local registry deliberately limits membership changes to three known identities.
// On an empty/bad snapshot keep the last known good set; do not fail every RPC.
func refresh(r publisher, addrs []resolver.Address, body []byte, previous int) (int, error) {
	var ids []int
	if err := json.Unmarshal(body, &ids); err != nil {
		return previous, err
	}
	if len(ids) == 0 {
		return previous, fmt.Errorf("empty snapshot")
	}
	mask := 0
	var list []resolver.Address
	for _, id := range ids {
		if id < 0 || id >= len(addrs) || mask&(1<<id) != 0 {
			return previous, fmt.Errorf("invalid or repeated member %d", id)
		}
		mask |= 1 << id
		list = append(list, addrs[id])
	}
	if mask != previous {
		r.UpdateState(resolver.State{Addresses: list})
	}
	return mask, nil
}
func poll(r publisher, addrs []resolver.Address, last int) int {
	raw, err := os.ReadFile(*membership)
	if err == nil {
		last, err = refresh(r, addrs, raw, last)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "registry: retaining last valid snapshot:", err)
	}
	return last
}
