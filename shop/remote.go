package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// remote is one HTTP client per downstream service. It implements the same interfaces as the modules.
type remote struct {
	base  string
	delay time.Duration // optional artificial network delay per call
}

var client = &http.Client{Transport: &http.Transport{MaxIdleConns: 2000, MaxIdleConnsPerHost: 500, IdleConnTimeout: time.Minute}}

type call struct {
	OrderID string `json:"order_id,omitempty"`
	Items   []Item `json:"items,omitempty"`
	SKUs    []int  `json:"skus,omitempty"`
	Cents   int64  `json:"cents,omitempty"`
}

func post[T any](ctx context.Context, r remote, path string, in call) (T, error) {
	var out T
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	body, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.base+path, bytes.NewReader(body))
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, resp.Body)
		return out, fmt.Errorf("%s: %s", path, resp.Status)
	}
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

func (r remote) Products(ctx context.Context, skus []int) ([]Product, error) {
	return post[[]Product](ctx, r, "/products", call{SKUs: skus})
}
func (r remote) Quote(ctx context.Context, items []Item) (int64, error) {
	return post[int64](ctx, r, "/quote", call{Items: items})
}
func (r remote) For(ctx context.Context, skus []int) ([]int, error) {
	return post[[]int](ctx, r, "/related", call{SKUs: skus})
}
func (r remote) Reserve(ctx context.Context, orderID string, items []Item) error {
	_, err := post[bool](ctx, r, "/reserve", call{OrderID: orderID, Items: items})
	return err
}
func (r remote) Release(ctx context.Context, orderID string) error {
	_, err := post[bool](ctx, r, "/release", call{OrderID: orderID})
	return err
}
func (r remote) Charge(ctx context.Context, orderID string, cents int64) error {
	_, err := post[bool](ctx, r, "/charge", call{OrderID: orderID, Cents: cents})
	return err
}
func (r remote) Refund(ctx context.Context, orderID string) error {
	_, err := post[bool](ctx, r, "/refund", call{OrderID: orderID})
	return err
}

// serve exposes one module method over HTTP.
func serve[T any](mux *http.ServeMux, path string, fn func(context.Context, call) (T, error)) {
	mux.HandleFunc("POST "+path, func(w http.ResponseWriter, req *http.Request) {
		var in call
		if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out, err := fn(req.Context(), in)
		reply(w, out, err)
	})
}

func reply(w http.ResponseWriter, out any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
