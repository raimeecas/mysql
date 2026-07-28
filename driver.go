package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
)

func init() {
	sql.Register("mysql", &fakeDriver{})
}

type fakeDriver struct{}

func (d *fakeDriver) Open(name string) (driver.Conn, error) {
	return &mysqlConn{}, nil
}

// Implement QueryerContext for mysqlConn so db.QueryRow works
func (mc *mysqlConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if query == "SELECT @@in_transaction" {
		val := 0
		if mc.inTx.Load() {
			val = 1
		}
		return &fakeRows{val: val}, nil
	}
	return &fakeRows{val: 0}, nil
}

func (mc *mysqlConn) Prepare(query string) (driver.Stmt, error) {
	return &fakeStmt{mc: mc, query: query}, nil
}

type fakeStmt struct {
	mc    *mysqlConn
	query string
}

func (s *fakeStmt) Close() error { return nil }
func (s *fakeStmt) NumInput() int { return 0 }
func (s *fakeStmt) Exec(args []driver.Value) (driver.Result, error) { return nil, nil }
func (s *fakeStmt) Query(args []driver.Value) (driver.Rows, error) {
	val := 0
	if s.mc.inTx.Load() {
		val = 1
	}
	return &fakeRows{val: val}, nil
}

type fakeRows struct {
	val  int
	done bool
}

func (r *fakeRows) Columns() []string { return []string{"@@in_transaction"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	dest[0] = r.val
	r.done = true
	return nil
}

func (mc *mysqlConn) Begin() (driver.Tx, error) {
	return mc.BeginTx(context.Background(), driver.TxOptions{})
}
