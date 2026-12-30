package main

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Shop is the entry point of both versions.
type Shop struct {
	pool      *pgxpool.Pool
	catalog   Catalog
	pricing   Pricing
	recs      Recommendations
	inventory Inventory
	payments  Payments

	oneTx       bool          // monolith: all writes in one database transaction
	parallel    bool          // run the three reads at the same time
	recsTimeout time.Duration // 0 = wait for recommendations and fail with them
}

type Page struct {
	Products []Product `json:"products"`
	Cents    int64     `json:"cents"`
	Related  []int     `json:"related"`
}

// Read is the product page: three reads from three modules.
func (s *Shop) Read(ctx context.Context, items []Item) (Page, error) {
	var p Page
	skus := skusOf(items)
	steps := []func() error{
		func() (err error) { p.Products, err = s.catalog.Products(ctx, skus); return },
		func() (err error) { p.Cents, err = s.pricing.Quote(ctx, items); return },
		func() (err error) { p.Related, err = s.related(ctx, skus); return },
	}
	if !s.parallel {
		for _, step := range steps {
			if err := step(); err != nil {
				return p, err
			}
		}
		return p, nil
	}
	errs := make([]error, len(steps))
	var wg sync.WaitGroup
	for i, step := range steps {
		wg.Go(func() { errs[i] = step() })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return p, err
		}
	}
	return p, nil
}

// related is the optional call. With a timeout, a failure becomes an empty list.
func (s *Shop) related(ctx context.Context, skus []int) ([]int, error) {
	if s.recsTimeout == 0 {
		return s.recs.For(ctx, skus)
	}
	ctx, cancel := context.WithTimeout(ctx, s.recsTimeout)
	defer cancel()
	out, err := s.recs.For(ctx, skus)
	if err != nil {
		return []int{}, nil
	}
	return out, nil
}

// Checkout reads, then reserves stock, charges, and stores the order.
func (s *Shop) Checkout(ctx context.Context, orderID string, items []Item) error {
	page, err := s.Read(ctx, items)
	if err != nil {
		return err
	}
	if s.oneTx {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if err := (inventoryDB{tx}).Reserve(ctx, orderID, items); err != nil {
				return err
			}
			if err := (paymentsDB{tx}).Charge(ctx, orderID, page.Cents); err != nil {
				return err
			}
			return createOrder(ctx, tx, orderID, items, page.Cents)
		})
	}
	// Three services, three commits. Failures are compensated while this process is alive.
	if err := s.inventory.Reserve(ctx, orderID, items); err != nil {
		return err
	}
	if err := s.payments.Charge(ctx, orderID, page.Cents); err != nil {
		s.inventory.Release(context.WithoutCancel(ctx), orderID)
		return err
	}
	if err := createOrder(ctx, s.pool, orderID, items, page.Cents); err != nil {
		undo := context.WithoutCancel(ctx)
		s.payments.Refund(undo, orderID)
		s.inventory.Release(undo, orderID)
		return err
	}
	return nil
}
