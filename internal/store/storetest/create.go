// Package storetest builds explicitly initialized disposable database fixtures.
package storetest

import (
	"context"
	"database/sql"
	"energy-mk/internal/store"
)

func Create(ctx context.Context, path string, opts ...store.Option) (*sql.DB, error) {
	if err := store.Initialize(ctx, path, opts...); err != nil {
		return nil, err
	}
	return store.Open(ctx, path, opts...)
}
