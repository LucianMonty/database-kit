package config

import (
	"fmt"
	"os"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config 是监测程序的顶层配置。
type Config struct {
	SQLite         SQLiteConfig  `yaml:"sqlite"`
	CollectTimeout time.Duration `yaml:"collect_timeout"`
	Targets        []Target      `yaml:"targets"`
}

// SQLiteConfig 指定快照存储路径。
type SQLiteConfig struct {
	Path string `yaml:"path"`
}

// Target 描述一个被监测的数据库目标。
type Target struct {
	Name               string        `yaml:"name"`
	Type               string        `yaml:"type"` // "clickhouse" | "mongodb"
	DSN                string        `yaml:"dsn"`
	CollectTimeout     time.Duration `yaml:"collect_timeout"`     // 覆盖全局值，0 表示使用全局
	CollectConcurrency int           `yaml:"collect_concurrency"` // 仅 MongoDB 有效
	Include            FilterConfig  `yaml:"include"`
	Exclude            FilterConfig  `yaml:"exclude"`
}

// FilterConfig 白名单/黑名单配置。
type FilterConfig struct {
	Databases []string `yaml:"databases"`
}

// 内置系统库黑名单。
var builtinExclude = map[string][]string{
	"clickhouse": {"system", "information_schema", "INFORMATION_SCHEMA"},
	"mongodb":    {"admin", "local", "config"},
}

const (
	defaultTimeout     = 300 * time.Second
	defaultConcurrency = 4
)

// Load 从 YAML 文件加载配置，并应用默认值。
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config %q: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config %q: %w", path, err)
	}

	if cfg.CollectTimeout == 0 {
		cfg.CollectTimeout = defaultTimeout
	}

	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if t.Name == "" {
			return nil, fmt.Errorf("target[%d]: missing required field 'name'", i)
		}
		if t.Type == "" {
			return nil, fmt.Errorf("target %q: missing required field 'type'", t.Name)
		}
		if t.DSN == "" {
			return nil, fmt.Errorf("target %q: missing required field 'dsn'", t.Name)
		}
		if t.CollectTimeout == 0 {
			t.CollectTimeout = cfg.CollectTimeout
		}
		if t.CollectConcurrency == 0 {
			t.CollectConcurrency = defaultConcurrency
		}
	}

	return &cfg, nil
}

// EffectiveTimeout 返回 target 生效的采集超时时间。
func (t *Target) EffectiveTimeout(global time.Duration) time.Duration {
	if t.CollectTimeout > 0 {
		return t.CollectTimeout
	}
	return global
}

// IsDBAllowed 判断指定数据库名是否应被采集。
// include 不为空时，仅允许 include 中的库；
// 否则排除内置系统库 + 用户配置的 exclude 库。
func (t *Target) IsDBAllowed(dbName string) bool {
	if len(t.Include.Databases) > 0 {
		for _, d := range t.Include.Databases {
			if d == dbName {
				return true
			}
		}
		return false
	}

	// 检查内置黑名单
	for _, d := range builtinExclude[t.Type] {
		if d == dbName {
			return false
		}
	}
	// 检查用户配置黑名单
	for _, d := range t.Exclude.Databases {
		if d == dbName {
			return false
		}
	}
	return true
}
