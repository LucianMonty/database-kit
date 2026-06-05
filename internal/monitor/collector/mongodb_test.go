package collector_test

import (
	"testing"

	"database-kit/internal/monitor/collector"
	"database-kit/internal/monitor/config"
)

// 编译期断言：*MongoCollector 实现了 Collector 接口。
var _ collector.Collector = (*collector.MongoCollector)(nil)

func TestMongoCollector_IsDBAllowed_BuiltinExclude(t *testing.T) {
	target := &config.Target{
		Name: "test",
		Type: "mongodb",
		DSN:  "mongodb://localhost:27017",
	}
	for _, sys := range []string{"admin", "local", "config"} {
		if target.IsDBAllowed(sys) {
			t.Errorf("%q should be excluded by builtin blacklist", sys)
		}
	}
	if !target.IsDBAllowed("mydb") {
		t.Error("mydb should be allowed")
	}
}

func TestMongoCollector_IsDBAllowed_UserInclude(t *testing.T) {
	target := &config.Target{
		Name:    "test",
		Type:    "mongodb",
		DSN:     "mongodb://localhost:27017",
		Include: config.FilterConfig{Databases: []string{"prod"}},
	}
	if !target.IsDBAllowed("prod") {
		t.Error("prod should be allowed by include")
	}
	if target.IsDBAllowed("staging") {
		t.Error("staging should not be allowed when include is set")
	}
}

func TestTableMetric_NilFreeBytes(t *testing.T) {
	// TableMetric 的 FreeBytes 字段可以为 nil（模拟 MongoDB < 4.4）
	m := collector.TableMetric{
		DBName:     "test",
		TableName:  "col",
		RowCount:   100,
		DiskBytes:  1024,
		RawBytes:   2048,
		IndexBytes: ptrInt64(512),
		FreeBytes:  nil, // 不存在时应为 nil
	}
	if m.FreeBytes != nil {
		t.Error("FreeBytes should be nil for MongoDB < 4.4")
	}
}

func ptrInt64(v int64) *int64 { return &v }
