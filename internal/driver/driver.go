package driver

import "context"

// Driver 是所有数据库驱动的统一接口。
type Driver interface {
	// Connect 建立与数据库的连接。
	Connect(ctx context.Context) error
	// Ping 检查数据库连接的可用性。
	Ping(ctx context.Context) error
	// Close 关闭连接并释放资源。
	Close() error
}
