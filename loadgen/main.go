// loadgen sends requests at a fixed rate (open loop) or from a fixed number of
// clients (closed loop) and prints one JSON line. In open loop the latency clock
// starts at the planned send time, so a stalled server cannot hide its own delay.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type item struct {
	SKU int `json:"sku"`
	Qty int `json:"qty"`
}

func main() {
	urls := flag.String("urls", "", "comma-separated URLs, called in turn")
	rate := flag.Int("rate", 0, "requests per second (open loop)")
	clients := flag.Int("clients", 0, "concurrent clients (closed loop)")
	dur := flag.Duration("d", 10*time.Second, "measured duration")
	warm := flag.Duration("warm", 3*time.Second, "warm-up, not counted")
	timeout := flag.Duration("timeout", 2*time.Second, "client timeout")
	flag.Parse()
	targets := strings.Split(*urls, ",")
	c := &http.Client{Timeout: *timeout, Transport: &http.Transport{MaxIdleConns: 4000, MaxIdleConnsPerHost: 2000}}

	var mu sync.Mutex
	var lat []float64
	var ok, failed atomic.Int64
	measureFrom := time.Now().Add(*warm)
	end := measureFrom.Add(*dur)

	one := func(n int, start time.Time) {
		id := make([]byte, 12)
		rand.Read(id)
		first := 1 + mrand.IntN(4000)
		items := []item{{first, 1}, {first + 1 + mrand.IntN(400), 2}, {first + 500 + mrand.IntN(400), 1}}
		body, _ := json.Marshal(map[string]any{"order_id": hex.EncodeToString(id), "items": items, "skus": []int{first}})
		resp, err := c.Post(targets[n%len(targets)], "application/json", bytes.NewReader(body))
		good := false
		if err == nil {
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			good = err == nil && resp.StatusCode == 200
		}
		ms := float64(time.Since(start).Microseconds()) / 1000
		if start.Before(measureFrom) {
			return
		}
		if !good {
			failed.Add(1)
			return
		}
		ok.Add(1)
		mu.Lock()
		lat = append(lat, ms)
		mu.Unlock()
	}

	var wg sync.WaitGroup
	if *rate > 0 {
		gap := time.Second / time.Duration(*rate)
		next := time.Now()
		for n := 0; next.Before(end); n++ {
			time.Sleep(time.Until(next))
			start := next
			wg.Go(func() { one(n, start) })
			next = next.Add(gap)
		}
	} else {
		for w := range *clients {
			wg.Go(func() {
				for n := w; time.Now().Before(end); n++ {
					one(n, time.Now())
				}
			})
		}
	}
	wg.Wait()
	slices.Sort(lat)
	q := func(p float64) float64 {
		if len(lat) == 0 {
			return 0
		}
		return lat[min(len(lat)-1, int(p*float64(len(lat))))]
	}
	out, _ := json.Marshal(map[string]any{
		"ok": ok.Load(), "failed": failed.Load(), "rps": float64(ok.Load()) / dur.Seconds(),
		"p50": q(.5), "p95": q(.95), "p99": q(.99),
	})
	fmt.Println(string(out))
}
