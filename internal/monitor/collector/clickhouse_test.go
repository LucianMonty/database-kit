package collector_test

import (
	"testing"

	"database-kit/internal/monitor/collector"
	"database-kit/internal/monitor/config"
)

// 编译期断言：*CHCollector 实现了 Collector 接口。
var _ collector.Collector = (*collector.CHCollector)(nil)

func TestCHCollector_IsDBAllowed_BuiltinExclude(t *testing.T) {
	target := &config.Target{
		Name: "test",
		Type: "clickhouse",
		DSN:  "clickhouse://localhost:9000",
	}
	// system 库应被内置黑名单排除
	if target.IsDBAllowed("system") {
		t.Error("system should be excluded")
	}
	if target.IsDBAllowed("information_schema") {
		t.Error("information_schema should be excluded")
	}
	if !target.IsDBAllowed("mydb") {
		t.Error("mydb should be allowed")
	}
}

func TestCHCollector_IsDBAllowed_UserInclude(t *testing.T) {
	target := &config.Target{
		Name:    "test",
		Type:    "clickhouse",
		DSN:     "clickhouse://localhost:9000",
		Include: config.FilterConfig{Databases: []string{"analytics"}},
	}
	if !target.IsDBAllowed("analytics") {
		t.Error("analytics should be allowed by include")
	}
	if target.IsDBAllowed("logs") {
		t.Error("logs should not be allowed when include is set")
	}
}
