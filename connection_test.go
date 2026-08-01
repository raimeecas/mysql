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
	"errors"
	"net"
	"testing"
	"time"
)

// mockConn simulates a network connection with controllable delay
type mockConn struct {
	net.Conn
	writeDelay time.Duration
	closed     bool
}

func (m *mockConn) Write(b []byte) (n int, err error) {
	if m.closed {
		return 0, errors.New("connection closed")
	}
	if m.writeDelay > 0 {
		time.Sleep(m.writeDelay)
	}
	return len(b), nil
}

func (m *mockConn) Close() error {
	m.closed = true
	return nil
}

func (m *mockConn) Read(b []byte) (n int, err error) {
	return 0, errors.New("not implemented")
}

func (m *mockConn) LocalAddr() net.Addr                { return nil }
func (m *mockConn) RemoteAddr() net.Addr               { return nil }
func (m *mockConn) SetDeadline(t time.Time) error      { return nil }
func (m *mockConn) SetReadDeadline(t time.Time) error  { return nil }
func (m *mockConn) SetWriteDeadline(t time.Time) error { return nil }

// TestBeginTxContextCancellation verifies that when BeginTx is canceled,
// the connection is marked as bad and not returned to the pool
func TestBeginTxContextCancellation(t *testing.T) {
	// Create a mock connection with 100ms write delay
	mockNet := &mockConn{
		writeDelay: 100 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn:      mockNet,
		cfg:          &Config{},
		writeTimeout: 0,
		closed:       false,
	}

	// Create a context that times out before the write completes
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	// Attempt to begin transaction
	_, err := mc.BeginTx(ctx, driver.TxOptions{})

	// Should return an error
	if err == nil {
		t.Fatal("Expected error from BeginTx with canceled context")
	}

	// Should return driver.ErrBadConn to signal pool to discard connection
	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("Expected driver.ErrBadConn, got %v", err)
	}

	// Connection should be marked as closed
	if !mc.closed {
		t.Error("Connection should be marked as closed after context cancellation")
	}
}

// TestBeginTxContextCancellationDuringIsolationLevel verifies that
// cancellation during isolation level setting also marks connection as bad
func TestBeginTxContextCancellationDuringIsolationLevel(t *testing.T) {
	mockNet := &mockConn{
		writeDelay: 100 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn:      mockNet,
		cfg:          &Config{},
		writeTimeout: 0,
		closed:       false,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	// Attempt to begin transaction with isolation level
	_, err := mc.BeginTx(ctx, driver.TxOptions{
		Isolation: driver.IsolationLevel(sql.LevelSerializable),
	})

	if err == nil {
		t.Fatal("Expected error from BeginTx with canceled context")
	}

	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("Expected driver.ErrBadConn, got %v", err)
	}

	if !mc.closed {
		t.Error("Connection should be marked as closed after context cancellation")
	}
}

// TestBeginTxSuccessfulWithoutCancellation verifies normal operation
func TestBeginTxSuccessfulWithoutCancellation(t *testing.T) {
	mockNet := &mockConn{
		writeDelay: 10 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn:      mockNet,
		cfg:          &Config{},
		writeTimeout: 0,
		closed:       false,
	}

	// Context with sufficient timeout
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})

	if err != nil {
		t.Fatalf("Expected successful BeginTx, got error: %v", err)
	}

	if tx == nil {
		t.Fatal("Expected non-nil transaction")
	}

	if mc.closed {
		t.Error("Connection should not be closed after successful BeginTx")
	}
}

// TestBeginTxAlreadyClosedConnection verifies behavior with closed connection
func TestBeginTxAlreadyClosedConnection(t *testing.T) {
	mc := &mysqlConn{
		netConn: &mockConn{},
		cfg:     &Config{},
		closed:  true,
	}

	ctx := context.Background()
	_, err := mc.BeginTx(ctx, driver.TxOptions{})

	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("Expected driver.ErrBadConn for closed connection, got %v", err)
	}
}
