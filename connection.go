package mysql

import (
	"context"
	"database/sql/driver"
)

type mysqlConn struct {}

func (mc *mysqlConn) writeCommandPacketStr(command string, query string) error {
	return nil
}

func (mc *mysqlConn) Close() error {
	return nil
}

// BeginTx implements driver.ConnBeginTx
func (mc *mysqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	err := mc.writeCommandPacketStr("comQuery", "START TRANSACTION")
	if err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		mc.Close()
		return nil, driver.ErrBadConn
	default:
	}

	return nil, nil
}
