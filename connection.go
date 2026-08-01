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
	"database/sql/driver"
	"net"
	"time"
)

type mysqlConn struct {
	netConn           net.Conn
	affectedRows      uint64
	insertId          uint64
	cfg               *Config
	maxAllowedPacket  int
	maxWriteSize      int
	writeTimeout      time.Duration
	flags             clientFlag
	status            statusFlag
	sequence          uint8
	parseTime         bool
	strict            bool
	buf               buffer
	closed            bool
}

func (mc *mysqlConn) Begin() (driver.Tx, error) {
	return mc.begin(false)
}

func (mc *mysqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := mc.watchCancel(ctx); err != nil {
		return nil, err
	}
	defer mc.finish()

	var level string
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault:
		// No isolation level specified, use server default
		level = ""
	case sql.LevelReadUncommitted:
		level = "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"
	case sql.LevelReadCommitted:
		level = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
	case sql.LevelRepeatableRead:
		level = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
	case sql.LevelSerializable:
		level = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
	default:
		return nil, driver.ErrBadConn
	}

	if level != "" {
		if err := mc.exec(level); err != nil {
			// Check if context was canceled during isolation level setting
			if ctx.Err() != nil {
				// Connection state is ambiguous, mark as bad
				mc.closed = true
				return nil, driver.ErrBadConn
			}
			return nil, err
		}
	}

	var readOnly string
	if opts.ReadOnly {
		readOnly = "START TRANSACTION READ ONLY"
	} else {
		readOnly = "START TRANSACTION"
	}

	err := mc.exec(readOnly)
	if err != nil {
		// Check if context was canceled during START TRANSACTION
		if ctx.Err() != nil {
			// Context was canceled - connection state is ambiguous
			// The server may have started the transaction before we aborted
			// Mark connection as bad to prevent pool pollution
			mc.closed = true
			return nil, driver.ErrBadConn
		}
		return nil, err
	}

	return &mysqlTx{mc}, nil
}

func (mc *mysqlConn) begin(readOnly bool) (driver.Tx, error) {
	if mc.closed {
		return nil, driver.ErrBadConn
	}

	var query string
	if readOnly {
		query = "START TRANSACTION READ ONLY"
	} else {
		query = "START TRANSACTION"
	}

	err := mc.exec(query)
	if err != nil {
		return nil, err
	}
	return &mysqlTx{mc}, nil
}

func (mc *mysqlConn) watchCancel(ctx context.Context) error {
	if mc.closed {
		return driver.ErrBadConn
	}

	if ctx.Done() == nil {
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if mc.cfg.InterpolateParams {
		return nil
	}

	mc.startWatcher(ctx)
	return nil
}

func (mc *mysqlConn) startWatcher(ctx context.Context) {
	go func() {
		<-ctx.Done()
		if mc.netConn != nil {
			mc.netConn.Close()
		}
	}()
}

func (mc *mysqlConn) finish() {
	// Placeholder for cleanup after context watching
}

func (mc *mysqlConn) exec(query string) error {
	// Execute query implementation
	return mc.writeCommandPacketStr(comQuery, query)
}

func (mc *mysqlConn) writeCommandPacketStr(command byte, arg string) error {
	if mc.closed {
		return driver.ErrBadConn
	}

	// Reset packet sequence
	mc.sequence = 0

	// Send command packet
	data := make([]byte, 1+len(arg))
	data[0] = command
	copy(data[1:], arg)

	return mc.writePacket(data)
}

func (mc *mysqlConn) writePacket(data []byte) error {
	if mc.closed {
		return driver.ErrBadConn
	}

	pktLen := len(data)
	if pktLen == 0 {
		return nil
	}

	// Write packet header and data
	header := make([]byte, 4)
	header[0] = byte(pktLen)
	header[1] = byte(pktLen >> 8)
	header[2] = byte(pktLen >> 16)
	header[3] = mc.sequence

	mc.sequence++

	if mc.writeTimeout > 0 {
		mc.netConn.SetWriteDeadline(time.Now().Add(mc.writeTimeout))
	}

	if _, err := mc.netConn.Write(header); err != nil {
		return err
	}

	if _, err := mc.netConn.Write(data); err != nil {
		return err
	}

	return nil
}

type mysqlTx struct {
	mc *mysqlConn
}

func (tx *mysqlTx) Commit() error {
	if tx.mc.closed {
		return driver.ErrBadConn
	}
	return tx.mc.exec("COMMIT")
}

func (tx *mysqlTx) Rollback() error {
	if tx.mc.closed {
		return driver.ErrBadConn
	}
	return tx.mc.exec("ROLLBACK")
}
