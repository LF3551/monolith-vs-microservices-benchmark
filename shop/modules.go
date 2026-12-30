package main

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The modules below are the shop. They are identical in both architectures.
// Only the wiring in main.go decides whether a call is a function call or an HTTP request.

type Item struct {
	SKU int `json:"sku"`
	Qty int `json:"qty"`
}

type Product struct {
	SKU  int    `json:"sku"`
	Name string `json:"name"`
}

type Catalog interface {
	Products(ctx context.Context, skus []int) ([]Product, error)
}

type Pricing interface {
	Quote(ctx context.Context, items []Item) (int64, error)
}

type Recommendations interface {
	For(ctx context.Context, skus []int) ([]int, error)
}

type Inventory interface {
	Reserve(ctx context.Context, orderID string, items []Item) error
	Release(ctx context.Context, orderID string) error
}

type Payments interface {
	Charge(ctx context.Context, orderID string, cents int64) error
	Refund(ctx context.Context, orderID string) error
}

// DB is satisfied by a pool and by a transaction.
type DB interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func skusOf(items []Item) []int {
	out := make([]int, len(items))
	for i, it := range items {
		out[i] = it.SKU
	}
	return out
}

// ---- catalog

type catalogDB struct{ db DB }

func (c catalogDB) Products(ctx context.Context, skus []int) ([]Product, error) {
	rows, err := c.db.Query(ctx, `SELECT sku, name FROM products WHERE sku = ANY($1)`, skus)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Product])
}

// ---- pricing

type pricingDB struct{ db DB }

func (p pricingDB) Quote(ctx context.Context, items []Item) (int64, error) {
	rows, err := p.db.Query(ctx, `SELECT sku, cents FROM prices WHERE sku = ANY($1)`, skusOf(items))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	price := map[int]int64{}
	for rows.Next() {
		var sku int
		var cents int64
		if err := rows.Scan(&sku, &cents); err != nil {
			return 0, err
		}
		price[sku] = cents
	}
	var total int64
	for _, it := range items {
		total += price[it.SKU] * int64(it.Qty)
	}
	return total, rows.Err()
}

// ---- recommendations: the optional module, with two faults that can be switched on

type recommendationsDB struct {
	db     DB
	leakKB int
	hang   time.Duration
}

var (
	leakMu sync.Mutex
	leaked [][]byte
)

func (r recommendationsDB) For(ctx context.Context, skus []int) ([]int, error) {
	if r.leakKB > 0 {
		b := make([]byte, r.leakKB*1024)
		for i := 0; i < len(b); i += 4096 {
			b[i] = 1
		}
		leakMu.Lock()
		leaked = append(leaked, b)
		leakMu.Unlock()
	}
	if r.hang > 0 {
		select {
		case <-time.After(r.hang):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	rows, err := r.db.Query(ctx, `SELECT also_sku FROM related WHERE sku = ANY($1) LIMIT 5`, skus)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int])
}

// ---- inventory

type inventoryDB struct{ db DB }

func (s inventoryDB) Reserve(ctx context.Context, orderID string, items []Item) error {
	sorted := append([]Item(nil), items...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a].SKU < sorted[b].SKU })
	return inTx(ctx, s.db, func(tx DB) error {
		for _, it := range sorted {
			if _, err := tx.Exec(ctx, `UPDATE stock SET qty = qty - $2 WHERE sku = $1`, it.SKU, it.Qty); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO reservations (order_id, sku, qty) VALUES ($1,$2,$3)`, orderID, it.SKU, it.Qty); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s inventoryDB) Release(ctx context.Context, orderID string) error {
	return inTx(ctx, s.db, func(tx DB) error {
		_, err := tx.Exec(ctx, `WITH gone AS (DELETE FROM reservations WHERE order_id = $1 RETURNING sku, qty)
			UPDATE stock SET qty = stock.qty + gone.qty FROM gone WHERE stock.sku = gone.sku`, orderID)
		return err
	})
}

// ---- payments: a local ledger. A real payment provider sits outside every transaction.

type paymentsDB struct{ db DB }

func (p paymentsDB) Charge(ctx context.Context, orderID string, cents int64) error {
	_, err := p.db.Exec(ctx, `INSERT INTO payments (order_id, cents) VALUES ($1,$2)`, orderID, cents)
	return err
}

func (p paymentsDB) Refund(ctx context.Context, orderID string) error {
	_, err := p.db.Exec(ctx, `DELETE FROM payments WHERE order_id = $1`, orderID)
	return err
}

// ---- orders

func createOrder(ctx context.Context, db DB, orderID string, items []Item, cents int64) error {
	return inTx(ctx, db, func(tx DB) error {
		if _, err := tx.Exec(ctx, `INSERT INTO orders (id, cents) VALUES ($1,$2)`, orderID, cents); err != nil {
			return err
		}
		for _, it := range items {
			if _, err := tx.Exec(ctx, `INSERT INTO order_items (order_id, sku, qty) VALUES ($1,$2,$3)`, orderID, it.SKU, it.Qty); err != nil {
				return err
			}
		}
		return nil
	})
}

// inTx opens a transaction on a pool and reuses the one it is given otherwise.
func inTx(ctx context.Context, db DB, fn func(DB) error) error {
	pool, ok := db.(*pgxpool.Pool)
	if !ok {
		return fn(db)
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return fn(tx) })
}

const (
	schemaCatalog = `CREATE TABLE products (sku int PRIMARY KEY, name text NOT NULL);
		INSERT INTO products SELECT g, 'Product ' || g FROM generate_series(1, 5000) g;`
	schemaPricing = `CREATE TABLE prices (sku int PRIMARY KEY, cents bigint NOT NULL);
		INSERT INTO prices SELECT g, 500 + (g * 37) % 9500 FROM generate_series(1, 5000) g;`
	schemaRecommendations = `CREATE TABLE related (sku int, also_sku int, PRIMARY KEY (sku, also_sku));
		INSERT INTO related SELECT g, 1 + (g * k * 13) % 5000 FROM generate_series(1, 5000) g, generate_series(1, 5) k ON CONFLICT DO NOTHING;`
	schemaInventory = `CREATE TABLE stock (sku int PRIMARY KEY, qty int NOT NULL);
		CREATE TABLE reservations (order_id text, sku int, qty int, PRIMARY KEY (order_id, sku));
		INSERT INTO stock SELECT g, 100000000 FROM generate_series(1, 5000) g;`
	schemaPayments = `CREATE TABLE payments (order_id text PRIMARY KEY, cents bigint NOT NULL);`
	schemaShop     = `CREATE TABLE orders (id text PRIMARY KEY, cents bigint NOT NULL, created_at timestamptz DEFAULT now());
		CREATE TABLE order_items (order_id text, sku int, qty int, PRIMARY KEY (order_id, sku));
		CREATE TABLE carts (session int, sku int, qty int, PRIMARY KEY (session, sku));`
)
