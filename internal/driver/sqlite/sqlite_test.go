package sqlite_test

import (
	"context"
	"testing"

	"database-kit/internal/driver"
	sqdriver "database-kit/internal/driver/sqlite"
)

// 编译期断言：*Driver 实现了 driver.Driver 接口。
var _ driver.Driver = (*sqdriver.Driver)(nil)

func TestMemoryMode_FullLifecycle(t *testing.T) {
	d := sqdriver.New(":memory:")

	if err := d.Connect(context.Background()); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}

	if err := d.Ping(context.Background()); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if err := d.Ping(context.Background()); err == nil {
		t.Fatal("expected Ping to fail after Close")
	}
}
