package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync/atomic"
)

type mysqlConn struct {
	closed atomic.Bool
	inTx   atomic.Bool
}

func (mc *mysqlConn) watchCancel(ctx context.Context) error {
	return nil
}

func (mc *mysqlConn) finish() {}

func (mc *mysqlConn) exec(query string) error {
	if query == "START TRANSACTION" {
		mc.inTx.Store(true)
	}
	return nil
}

func (mc *mysqlConn) Close() error {
	mc.closed.Store(true)
	mc.inTx.Store(false)
	return nil
}

func mapIsolationLevel(level driver.IsolationLevel) (string, error) {
	return "READ COMMITTED", nil
}

// checkConnErr evaluates errors during command execution.
func (mc *mysqlConn) checkConnErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		_ = mc.Close()
		return driver.ErrBadConn
	}
	return err
}

// BeginTx implements driver.ConnBeginTx.
func (mc *mysqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := mc.watchCancel(ctx); err != nil {
		return nil, err
	}
	defer mc.finish()

	if mc.closed.Load() {
		return nil, driver.ErrBadConn
	}

	// Configure transaction isolation level if requested
	if opts.Isolation != driver.IsolationLevel(sql.LevelDefault) {
		level, err := mapIsolationLevel(opts.Isolation)
		if err != nil {
			return nil, err
		}
		if err := mc.exec("SET TRANSACTION ISOLATION LEVEL " + level); err != nil {
			return nil, mc.checkConnErr(ctx, err)
		}
	}

	// Configure read-only mode if requested
	if opts.ReadOnly {
		if err := mc.exec("SET TRANSACTION READ ONLY"); err != nil {
			return nil, mc.checkConnErr(ctx, err)
		}
	}

	// Check context prior to sending START TRANSACTION command
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Execute START TRANSACTION command
	if err := mc.exec("START TRANSACTION"); err != nil {
		return nil, mc.checkConnErr(ctx, err)
	}

	// Context cancellation safety check:
	// If context was canceled or timed out while or right after executing START TRANSACTION,
	// the connection is now in an active transaction state on the MySQL server.
	// Returning ctx.Err() directly would cause database/sql to put this "dirty" connection
	// back into the free pool. We must mark/close the connection and return driver.ErrBadConn.
	if err := ctx.Err(); err != nil {
		_ = mc.Close() // Close TCP connection to guarantee MySQL server rolls back tx state
		return nil, driver.ErrBadConn
	}

	return &mysqlTx{mc}, nil
}

type mysqlTx struct {
	mc *mysqlConn
}

func (tx *mysqlTx) Commit() error {
	tx.mc.inTx.Store(false)
	return nil
}

func (tx *mysqlTx) Rollback() error {
	tx.mc.inTx.Store(false)
	return nil
}
