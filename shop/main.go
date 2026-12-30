package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	n, err := strconv.Atoi(env(k, strconv.Itoa(def)))
	if err != nil {
		log.Fatalf("%s: %v", k, err)
	}
	return n
}

func envMS(k string) time.Duration { return time.Duration(envInt(k, 0)) * time.Millisecond }

func main() {
	role := env("ROLE", "monolith")
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(env("DATABASE_URL", ""))
	if err != nil {
		log.Fatal(err)
	}
	cfg.MaxConns = int32(envInt("POOL", 10))
	cfg.MinConns = cfg.MaxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}

	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		schemas := map[string]string{
			"catalog": schemaCatalog, "pricing": schemaPricing, "recommendations": schemaRecommendations,
			"inventory": schemaInventory, "payments": schemaPayments, "shop": schemaShop,
			"monolith": schemaCatalog + schemaPricing + schemaRecommendations + schemaInventory + schemaPayments + schemaShop,
		}
		if _, err := pool.Exec(ctx, schemas[role]); err != nil {
			log.Fatal(err)
		}
		return
	}

	recs := recommendationsDB{pool, envInt("LEAK_KB", 0), envMS("HANG_MS")}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /rss", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, rssKB()) })

	switch role {
	case "monolith", "shop":
		s := &Shop{pool: pool, parallel: env("PARALLEL", "0") == "1", recsTimeout: envMS("RECS_TIMEOUT_MS")}
		if role == "monolith" {
			s.oneTx = true
			s.catalog, s.pricing, s.recs = catalogDB{pool}, pricingDB{pool}, recs
		} else {
			delay := time.Duration(envInt("HOP_DELAY_US", 0)) * time.Microsecond
			to := func(name string) remote { return remote{"http://" + name + ":8080", delay} }
			s.catalog, s.pricing, s.recs = to("catalog"), to("pricing"), to("recommendations")
			s.inventory, s.payments = to("inventory"), to("payments")
		}
		serve(mux, "/page", func(ctx context.Context, c call) (Page, error) { return s.Read(ctx, c.Items) })
		serve(mux, "/checkout", func(ctx context.Context, c call) (bool, error) {
			err := s.Checkout(ctx, c.OrderID, c.Items)
			return err == nil, err
		})
	case "catalog":
		serve(mux, "/products", func(ctx context.Context, c call) ([]Product, error) { return catalogDB{pool}.Products(ctx, c.SKUs) })
	case "pricing":
		serve(mux, "/quote", func(ctx context.Context, c call) (int64, error) { return pricingDB{pool}.Quote(ctx, c.Items) })
	case "recommendations":
		serve(mux, "/related", func(ctx context.Context, c call) ([]int, error) { return recs.For(ctx, c.SKUs) })
	case "inventory":
		serve(mux, "/reserve", func(ctx context.Context, c call) (bool, error) {
			err := inventoryDB{pool}.Reserve(ctx, c.OrderID, c.Items)
			return err == nil, err
		})
		serve(mux, "/release", func(ctx context.Context, c call) (bool, error) {
			err := inventoryDB{pool}.Release(ctx, c.OrderID)
			return err == nil, err
		})
	case "payments":
		serve(mux, "/charge", func(ctx context.Context, c call) (bool, error) {
			err := paymentsDB{pool}.Charge(ctx, c.OrderID, c.Cents)
			return err == nil, err
		})
		serve(mux, "/refund", func(ctx context.Context, c call) (bool, error) {
			err := paymentsDB{pool}.Refund(ctx, c.OrderID)
			return err == nil, err
		})
	case "direct":
	default:
		log.Fatalf("unknown role %q", role)
	}

	// The layout of arXiv 2608.15668: the client calls each area directly and
	// no service calls another one. Used only by the "direct" experiment.
	if role == "monolith" || role == "direct" {
		serve(mux, "/direct/list", func(ctx context.Context, c call) ([]Product, error) {
			from := c.SKUs[0]
			skus := make([]int, 50)
			for i := range skus {
				skus[i] = 1 + (from+i)%5000
			}
			return catalogDB{pool}.Products(ctx, skus)
		})
		serve(mux, "/direct/order", func(ctx context.Context, c call) (bool, error) {
			err := createOrder(ctx, pool, c.OrderID, c.Items, 1)
			return err == nil, err
		})
		serve(mux, "/direct/cart", func(ctx context.Context, c call) (bool, error) {
			for _, it := range c.Items {
				if _, err := pool.Exec(ctx, `INSERT INTO carts (session, sku, qty) VALUES ($1,$2,$3)
					ON CONFLICT (session, sku) DO UPDATE SET qty = EXCLUDED.qty`, c.SKUs[0], it.SKU, it.Qty); err != nil {
					return false, err
				}
			}
			return true, nil
		})
	}

	log.Printf("%s up", role)
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func rssKB() string {
	b, _ := os.ReadFile("/proc/self/status")
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "VmRSS:"); ok {
			return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB"))
		}
	}
	return "0"
}
