package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Driver 封装 PostgreSQL 连接。
type Driver struct {
	dsn  string
	conn *pgx.Conn
}

// New 创建一个新的 PostgreSQL Driver，dsn 为 postgres://user:pass@host:port/db 格式。
func New(dsn string) *Driver {
	return &Driver{dsn: dsn}
}

// Connect 建立到 PostgreSQL 的连接。
func (d *Driver) Connect(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, d.dsn)
	if err != nil {
		return err
	}
	d.conn = conn
	return nil
}

// Ping 验证连接可用性。
func (d *Driver) Ping(ctx context.Context) error {
	return d.conn.Ping(ctx)
}

// Close 关闭连接。
func (d *Driver) Close() error {
	return d.conn.Close(context.Background())
}
