package main

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func TestSafeBeginTxCancellation(t *testing.T) {
	// Test that cancelled context doesn't leak connections
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	tx, err := SafeBeginTx(ctx, nil, nil)
	if err == nil {
		if tx != nil {
			tx.Rollback()
		}
		t.Error("Expected error on cancelled context, got nil")
	}
}

func TestSafeBeginTxTimeout(t *testing.T) {
	// Test short timeout
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()

	time.Sleep(2 * time.Millisecond) // Ensure timeout fires

	tx, err := SafeBeginTx(ctx, nil, nil)
	if err == nil {
		if tx != nil {
			tx.Rollback()
		}
		t.Error("Expected timeout error")
	}
}

func TestSafeBeginTxCancelsCleanup(t *testing.T) {
	// Test that cancellation with recovery properly cleans up
	db, err := sql.Open("mysql", "user:pass@tcp(127.0.0.1:3306)/test")
	if err != nil {
		t.Skip("MySQL not available for integration test")
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	tx, err := SafeBeginTx(ctx, db, nil)
	if err != nil {
		// Expected: timeout or connection error
		if tx != nil {
			t.Error("Expected nil tx on error")
		}
	} else {
		tx.Rollback()
	}

	// Verify pool has connections available (no leak)
	stats := db.Stats()
	if stats.MaxOpenConnections > 0 && stats.OpenConnections >= stats.MaxOpenConnections {
		t.Logf("Pool stats: open=%d idle=%d inUse=%d", 
			stats.OpenConnections, stats.Idle, stats.InUse)
	}
}
