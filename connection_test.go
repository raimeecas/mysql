package main

import (
	"context"
	"database/sql/driver"
	"testing"
)

func TestBeginTxContextCancellation(t *testing.T) {
	mc := &mysqlConn{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err == nil {
		if tx != nil {
			tx.Rollback()
		}
		t.Fatal("Expected BeginTx to fail with context canceled error, got nil")
	}

	if !mc.closed {
		t.Errorf("Expected connection to be closed upon context cancellation to prevent dirty pool connection")
	}

	if mc.inTransaction {
		t.Errorf("Expected inTransaction flag to be false after cancellation")
	}
}

func TestBeginTxSuccess(t *testing.T) {
	mc := &mysqlConn{}
	ctx := context.Background()

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("Expected BeginTx to succeed, got %v", err)
	}

	if !mc.inTransaction {
		t.Errorf("Expected inTransaction to be true")
	}

	err = tx.Commit()
	if err != nil {
		t.Fatalf("Expected Commit to succeed, got %v", err)
	}

	if mc.inTransaction {
		t.Errorf("Expected inTransaction to be false after commit")
	}
}
