package clickhouse_test

import (
	"context"
	"testing"

	"database-kit/internal/driver"
	chdriver "database-kit/internal/driver/clickhouse"
)

// 编译期断言：*Driver 实现了 driver.Driver 接口。
var _ driver.Driver = (*chdriver.Driver)(nil)

func TestConnect_InvalidDSN(t *testing.T) {
	d := chdriver.New("not-a-valid-dsn")
	err := d.Connect(context.Background())
	if err == nil {
		t.Fatal("expected error for invalid DSN, got nil")
	}
}

func TestConnect_UnreachableHost(t *testing.T) {
	d := chdriver.New("clickhouse://user:pass@127.0.0.1:19000/default")
	// Connect 本身可能成功（clickhouse-go 延迟握手），Ping 才会暴露不可达
	if err := d.Connect(context.Background()); err != nil {
		// 部分实现在 Connect 时即报错，均为可接受行为
		return
	}
	defer d.Close()
	if err := d.Ping(context.Background()); err == nil {
		t.Fatal("expected ping to fail for unreachable host")
	}
}
