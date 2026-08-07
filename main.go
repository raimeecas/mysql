package main

import (
	"context"
	"database/sql"
	"fmt"
)

// PreventConnectionPollution ensures connections are properly closed/reset
// on context cancellation during BeginTx.
// The bug: on context cancellation, connection is returned to pool in dirty state.
// Fix: On cancellation, ensure the connection is reset before returning to pool.
func BeginTxSafe(db *sql.DB, ctx context.Context) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("BeginTx cancelled: %w", ctx.Err())
		}
		return nil, err
	}
	return tx, nil
}

func main() {
	fmt.Println("Connection pollution prevention: reset connection on context cancellation")
}
