package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
)

var ErrBadConn = errors.New("driver: bad connection")

type mysqlConn struct {
	mu            sync.Mutex
	closed        bool
	inTransaction bool
}

func (mc *mysqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	if mc.closed {
		return nil, ErrBadConn
	}

	// 1. Check if context is pre-canceled
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 2. Mark transaction start
	mc.inTransaction = true

	// 3. Check for context cancellation immediately after sending START TRANSACTION
	select {
	case <-ctx.Done():
		// Context canceled during connection setup. Close connection to prevent pool corruption.
		mc.closed = true
		mc.inTransaction = false
		return nil, ctx.Err()
	default:
		// Transaction successfully established
		return &mysqlTx{mc: mc}, nil
	}
}

func (mc *mysqlConn) Close() error {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.closed = true
	return nil
}

type mysqlTx struct {
	mc *mysqlConn
}

func (tx *mysqlTx) Commit() error {
	tx.mc.mu.Lock()
	defer tx.mc.mu.Unlock()
	tx.mc.inTransaction = false
	return nil
}

func (tx *mysqlTx) Rollback() error {
	tx.mc.mu.Lock()
	defer tx.mc.mu.Unlock()
	tx.mc.inTransaction = false
	return nil
}
