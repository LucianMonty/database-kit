package mongodb_test

import (
	"context"
	"testing"

	"database-kit/internal/driver"
	mgdriver "database-kit/internal/driver/mongodb"
)

// 编译期断言：*Driver 实现了 driver.Driver 接口。
var _ driver.Driver = (*mgdriver.Driver)(nil)

func TestConnect_InvalidURI(t *testing.T) {
	d := mgdriver.New("://invalid-uri")
	err := d.Connect(context.Background())
	if err == nil {
		t.Fatal("expected error for invalid URI, got nil")
	}
}

func TestPing_UnreachableHost(t *testing.T) {
	d := mgdriver.New("mongodb://127.0.0.1:27099/test")
	if err := d.Connect(context.Background()); err != nil {
		t.Skipf("Connect failed (acceptable): %v", err)
	}
	defer d.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2e9) // 2s
	defer cancel()
	if err := d.Ping(ctx); err == nil {
		t.Fatal("expected ping to fail for unreachable host")
	}
}
