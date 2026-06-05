package sqlite

import (
	"context"
	"database/sql"

	_ "modernc.org/sqlite"
)

// Driver 封装 SQLite 数据库连接（支持文件路径和 :memory: 模式）。
type Driver struct {
	dsn string
	db  *sql.DB
}

// New 创建一个新的 SQLite Driver。
// dsn 可以是文件路径（如 "./data.db"）或 ":memory:"。
func New(dsn string) *Driver {
	return &Driver{dsn: dsn}
}

// Connect 打开 SQLite 数据库。
func (d *Driver) Connect(_ context.Context) error {
	db, err := sql.Open("sqlite", d.dsn)
	if err != nil {
		return err
	}
	d.db = db
	return nil
}

// Ping 执行 SELECT 1 验证数据库可用性。
func (d *Driver) Ping(ctx context.Context) error {
	return d.db.PingContext(ctx)
}

// Close 关闭底层 *sql.DB 并释放文件句柄。
func (d *Driver) Close() error {
	return d.db.Close()
}
