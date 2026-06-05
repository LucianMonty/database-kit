package optimize

import (
	"context"
	"time"
)

// Result holds the outcome of a single table/collection optimization.
type Result struct {
	DB       string
	Table    string
	Duration time.Duration
	Err      error
}

// Optimizer enumerates and optimizes tables for a specific database type.
type Optimizer interface {
	Tables(ctx context.Context, dbFilter []string) ([][2]string, error)
	Optimize(ctx context.Context, db, table string) (time.Duration, error)
}

func toSet(ss []string) map[string]bool {
	m := make(map[string]bool, len(ss))
	for _, s := range ss {
		m[s] = true
	}
	return m
}
