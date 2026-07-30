package main

import (
	"context"
	"database/sql"
	"testing"
)

func TestBeginTx_ContextCanceled_PreventsDirtyConnectionInPool(t *testing.T) {
	// Setup DB connection pool with MaxOpenConns = 1 to isolate pool connection reuse
	db, err := sql.Open("mysql", "user:password@tcp(127.0.0.1:3306)/testdb")
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// Create a pre-canceled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	// Attempt BeginTx with canceled context
	_, err = db.BeginTx(ctx, nil)
	if err == nil {
		t.Fatal("expected error from BeginTx with canceled context, got nil")
	}

	// Verify that subsequent queries do NOT execute inside an uncommitted transaction
	// If connection was returned dirty to the pool, status check or sub-queries would fail or show open tx
	var inTx int
	err = db.QueryRow("SELECT @@in_transaction").Scan(&inTx)
	if err != nil {
		t.Fatalf("failed to execute query on pooled connection: %v", err)
	}

	if inTx != 0 {
		t.Fatalf("expected connection pool to have non-transaction connection, but in_transaction = %d", inTx)
	}
}
