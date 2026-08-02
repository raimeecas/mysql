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
	"sync"
	"testing"
	"time"
)

// mockNetConn simulates a network connection with controllable write delay and deadline support
type mockNetConn struct {
	net.Conn
	writeDelay    time.Duration
	closed        bool
	writeDeadline time.Time
	mu            sync.Mutex
}

func (m *mockNetConn) Write(b []byte) (int, error) {
	m.mu.Lock()
	closed := m.closed
	deadline := m.writeDeadline
	m.mu.Unlock()

	if closed {
		return 0, errors.New("connection closed")
	}

	if m.writeDelay > 0 {
		if !deadline.IsZero() {
			select {
			case <-time.After(m.writeDelay):
			case <-time.After(time.Until(deadline)):
				m.mu.Lock()
				m.closed = true
				m.mu.Unlock()
				return 0, errors.New("write timeout")
			}
		} else {
			// Without deadline, we simulate blocking behavior but allow check cancellation via done channel in production
			// For testing simple cancellation, we sleep or wait for cancel in select
			time.Sleep(m.writeDelay)
		}
	}
	return len(b), nil
}

func (m *mockNetConn) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

func (m *mockNetConn) SetWriteDeadline(t time.Time) error {
	m.mu.Lock()
	m.writeDeadline = t
	// If deadline is in the past, simulate immediate timeout
	if !t.IsZero() && t.Before(time.Now()) {
		m.closed = true
	}
	m.mu.Unlock()
	return nil
}

func (m *mockNetConn) Read(b []byte) (int, error)         { return 0, nil }
func (m *mockNetConn) LocalAddr() net.Addr                { return nil }
func (m *mockNetConn) RemoteAddr() net.Addr               { return nil }
func (m *mockNetConn) SetDeadline(t time.Time) error      { return nil }
func (m *mockNetConn) SetReadDeadline(t time.Time) error  { return nil }

func TestBeginTxContextCancellation(t *testing.T) {
	mockNet := &mockNetConn{
		writeDelay: 100 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err == nil {
		t.Fatal("expected error from BeginTx with context timeout")
	}

	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("expected driver.ErrBadConn, got %v", err)
	}

	if !mc.closed {
		t.Error("expected connection to be marked closed")
	}

	mockNet.mu.Lock()
	netClosed := mockNet.closed
	mockNet.mu.Unlock()
	if !netClosed {
		t.Error("expected network connection to be closed")
	}
}

func TestBeginTxContextCancellationDuringIsolationSetting(t *testing.T) {
	mockNet := &mockNetConn{
		writeDelay: 100 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := mc.BeginTx(ctx, driver.TxOptions{
		Isolation: driver.IsolationLevel(sql.LevelSerializable),
	})
	if err == nil {
		t.Fatal("expected error from BeginTx with context timeout during isolation setting")
	}

	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("expected driver.ErrBadConn, got %v", err)
	}

	if !mc.closed {
		t.Error("expected connection to be marked closed")
	}

	mockNet.mu.Lock()
	netClosed := mockNet.closed
	mockNet.mu.Unlock()
	if !netClosed {
		t.Error("expected network connection to be closed")
	}
}

func TestBeginTxSuccess(t *testing.T) {
	mockNet := &mockNetConn{
		writeDelay: 5 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	tx, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("expected successful BeginTx, got error: %v", err)
	}

	if tx == nil {
		t.Fatal("expected non-nil transaction")
	}

	if mc.closed {
		t.Error("connection should not be closed on success")
	}

	mockNet.mu.Lock()
	netClosed := mockNet.closed
	mockNet.mu.Unlock()
	if netClosed {
		t.Error("network connection should not be closed on success")
	}
}

func TestBeginTxAlreadyClosedConnection(t *testing.T) {
	mc := &mysqlConn{
		netConn: &mockNetConn{},
		cfg:     &Config{},
		closed:  true,
	}

	ctx := context.Background()
	_, err := mc.BeginTx(ctx, driver.TxOptions{})

	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("expected driver.ErrBadConn for already closed connection, got %v", err)
	}
}

func TestBeginTxReadOnly(t *testing.T) {
	mockNet := &mockNetConn{}
	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	ctx := context.Background()
	tx, err := mc.BeginTx(ctx, driver.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("expected successful BeginTx with ReadOnly: true, got error: %v", err)
	}

	if tx == nil {
		t.Fatal("expected non-nil transaction")
	}
}

func TestBeginTxInvalidIsolation(t *testing.T) {
	mockNet := &mockNetConn{}
	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	ctx := context.Background()
	_, err := mc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(999)})
	if err == nil {
		t.Fatal("expected error for invalid isolation level")
	}
}

func TestBeginTxNetworkErrorWithoutCancellation(t *testing.T) {
	// Simulate connection already closed at network layer to trigger standard write error
	mockNet := &mockNetConn{closed: true}
	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	ctx := context.Background()
	_, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err == nil {
		t.Fatal("expected network write error")
	}

	// Should not mask simple network error as ErrBadConn unless context is canceled
	if errors.Is(err, driver.ErrBadConn) {
		t.Error("should not return driver.ErrBadConn for simple network write error without context cancellation")
	}
}

func TestBeginLegacy(t *testing.T) {
	mockNet := &mockNetConn{}
	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	tx, err := mc.Begin()
	if err != nil {
		t.Fatalf("expected successful legacy Begin, got error: %v", err)
	}

	if tx == nil {
		t.Fatal("expected non-nil transaction")
	}
}

func TestBeginTxCancelOnlyContextDuringWrite(t *testing.T) {
	mockNet := &mockNetConn{
		writeDelay: 100 * time.Millisecond,
	}

	mc := &mysqlConn{
		netConn: mockNet,
		cfg:     &Config{},
		closed:  false,
	}

	// Create a context with cancellation but no deadline (cancel-only)
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel the context after 50ms (during the mock query write delay)
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	_, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err == nil {
		t.Fatal("expected error from BeginTx with cancel-only context")
	}

	if !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("expected driver.ErrBadConn, got %v", err)
	}

	if !mc.closed {
		t.Error("expected connection to be marked closed after context cancellation")
	}

	mockNet.mu.Lock()
	netClosed := mockNet.closed
	mockNet.mu.Unlock()
	if !netClosed {
		t.Error("expected network connection to be closed after context cancellation")
	}
}
