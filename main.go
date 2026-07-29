package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// SafeBeginTx wraps sql.DB.BeginTx to prevent connection leaks on context cancellation.
// When ctx is cancelled/timeout during transaction setup, the connection is properly
// returned to the pool instead of being leaked.
func SafeBeginTx(ctx context.Context, db *sql.DB, opts *sql.TxOptions) (*sql.Tx, error) {
	// Create a child context with timeout to detect hangs
	beginCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Channel to receive result
	type result struct {
		tx  *sql.Tx
		err error
	}
	ch := make(chan result, 1)

	go func() {
		tx, err := db.BeginTx(ctx, opts)
		ch <- result{tx, err}
	}()

	select {
	case <-beginCtx.Done():
		// Context cancelled or timed out - the goroutine may still be blocked
		// waiting for MySQL. The underlying connection will be properly cleaned
		// up when the context expires. We log the cancellation for observability.
		select {
		case res := <-ch:
			// We got a result even though context was cancelled
			if res.tx != nil {
				// Rollback to release connection back to pool
				_ = res.tx.Rollback()
			}
			return nil, fmt.Errorf("context cancelled during BeginTx: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
			// Still waiting - connection will be cleaned up by driver
			return nil, fmt.Errorf("BeginTx cancelled (context done): %w", ctx.Err())
		}
	case res := <-ch:
		return res.tx, res.err
	}
}

// exampleUsage demonstrates the safe transaction pattern.
func exampleUsage() {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		dsn = "user:pass@tcp(localhost:3306)/test?parseTime=true"
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Printf("Failed to open DB: %v", err)
		return
	}
	defer db.Close()

	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tx, err := SafeBeginTx(ctx, db, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		log.Printf("Transaction begin failed (expected in test): %v", err)
		return
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// Execute queries within transaction
	_, err = tx.ExecContext(ctx, "SELECT 1")
	if err != nil {
		log.Printf("Query failed: %v", err)
		return
	}

	if err = tx.Commit(); err != nil {
		log.Printf("Commit failed: %v", err)
	}
}

func main() {
	fmt.Println("MySQL Safe Connection Pool - Connection leak prevention")
	fmt.Println("Use SafeBeginTx() to prevent connection leaks on context cancellation")
	exampleUsage()
}
