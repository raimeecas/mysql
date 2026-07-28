package mysql

import (
	"context"
	"database/sql/driver"
	"testing"
)

func TestBeginTxContextCancel(t *testing.T) {
	mc := &mysqlConn{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately
	
	_, err := mc.BeginTx(ctx, driver.TxOptions{})
	if err != context.Canceled && err != driver.ErrBadConn {
		t.Fatalf("expected context canceled or bad conn, got %v", err)
	}
}
