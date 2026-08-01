// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2012 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
	"time"
)

// TestBeginTx_ContextCanceledBeforeStart verifies that a pre-canceled context
// causes BeginTx to fail without leaking a connection
func TestBeginTx_ContextCanceledBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	mc := &mysqlConn{
		closed: false,
	}

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err == nil {
		tx.Rollback()
		t.Fatal("Expected BeginTx to fail with canceled context")
	}

	if err != context.Canceled {
		t.Errorf("Expected context.Canceled error, got: %v", err)
	}
}

// TestBeginTx_ContextCanceledDuringExecution simulates a context cancellation
// that occurs during the transaction start, verifying the connection is closed
func TestBeginTx_ContextCanceledDuringExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
	defer cancel()

	// Give the context time to expire
	time.Sleep(10 * time.Millisecond)

	mc := &mysqlConn{
		closed: false,
	}

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err == nil {
		tx.Rollback()
		t.Fatal("Expected BeginTx to fail with deadline exceeded")
	}

	if ctx.Err() == nil {
		t.Fatal("Context should be canceled")
	}

	// Verify connection was closed to prevent pool contamination
	if !mc.closed {
		t.Error("Connection should be closed after context cancellation during BeginTx")
	}
}

// TestBeginTx_SuccessfulTransaction verifies normal transaction flow
func TestBeginTx_SuccessfulTransaction(t *testing.T) {
	ctx := context.Background()

	mc := &mysqlConn{
		closed: false,
	}

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx should succeed with valid context: %v", err)
	}

	if tx == nil {
		t.Fatal("Transaction should not be nil")
	}

	// Verify connection is still open
	if mc.closed {
		t.Error("Connection should remain open after successful BeginTx")
	}

	err = tx.Commit()
	if err != nil {
		t.Errorf("Commit failed: %v", err)
	}
}

// TestBeginTx_ReadOnlyTransaction verifies read-only transaction option
func TestBeginTx_ReadOnlyTransaction(t *testing.T) {
	ctx := context.Background()

	mc := &mysqlConn{
		closed: false,
	}

	tx, err := mc.BeginTx(ctx, driver.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx with ReadOnly should succeed: %v", err)
	}

	if tx == nil {
		t.Fatal("Transaction should not be nil")
	}

	err = tx.Rollback()
	if err != nil {
		t.Errorf("Rollback failed: %v", err)
	}
}

// TestBeginTx_IsolationLevels verifies different isolation levels
func TestBeginTx_IsolationLevels(t *testing.T) {
	testCases := []struct {
		name      string
		isolation driver.IsolationLevel
	}{
		{"Default", driver.IsolationLevel(sql.LevelDefault)},
		{"ReadUncommitted", driver.IsolationLevel(sql.LevelReadUncommitted)},
		{"ReadCommitted", driver.IsolationLevel(sql.LevelReadCommitted)},
		{"RepeatableRead", driver.IsolationLevel(sql.LevelRepeatableRead)},
		{"Serializable", driver.IsolationLevel(sql.LevelSerializable)},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mc := &mysqlConn{
				closed: false,
			}

			tx, err := mc.BeginTx(ctx, driver.TxOptions{Isolation: tc.isolation})
			if err != nil {
				t.Fatalf("BeginTx with %s isolation should succeed: %v", tc.name, err)
			}

			if tx == nil {
				t.Fatal("Transaction should not be nil")
			}

			err = tx.Rollback()
			if err != nil {
				t.Errorf("Rollback failed: %v", err)
			}
		})
	}
}
