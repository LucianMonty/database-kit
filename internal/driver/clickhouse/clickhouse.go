package clickhouse

import (
	"context"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Driver 封装 ClickHouse 原生协议连接。
type Driver struct {
	dsn  string
	conn driver.Conn
}

// New 创建一个新的 ClickHouse Driver，dsn 为 clickhouse://user:pass@host:port/db 格式。
func New(dsn string) *Driver {
	return &Driver{dsn: dsn}
}

// Connect 解析 DSN 并建立到 ClickHouse 的连接。
func (d *Driver) Connect(ctx context.Context) error {
	opts, err := ch.ParseDSN(d.dsn)
	if err != nil {
		return err
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return err
	}
	d.conn = conn
	return nil
}

// Ping 检查 ClickHouse 连接是否正常。
func (d *Driver) Ping(ctx context.Context) error {
	return d.conn.Ping(ctx)
}

// Close 关闭连接。
func (d *Driver) Close() error {
	return d.conn.Close()
}
