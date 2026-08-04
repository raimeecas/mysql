package fix

import (
    "context"
    "database/sql"
)

// FixConnectionLeak ensures connections are properly returned to the pool
// when context is cancelled, preventing connection leaks.
func QueryWithContext(ctx context.Context, db *sql.DB, query string, args ...interface{}) (*sql.Rows, error) {
    conn, err := db.Conn(ctx)
    if err != nil {
        return nil, err
    }
    defer conn.Close()
    return conn.QueryContext(ctx, query, args...)
}
