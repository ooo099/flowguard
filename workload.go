package main

import "math/rand"

func workload(qps int) []int {
	rng := rand.New(rand.NewSource(*seed))
	plan := make([]int, qps*finish)
	for t := 0; t < finish; t++ {
		window := plan[t*qps : (t+1)*qps]
		for i := range window {
			window[i] = i % 2
		}
		rng.Shuffle(len(window), func(i, j int) { window[i], window[j] = window[j], window[i] })
	}
	return plan
}
