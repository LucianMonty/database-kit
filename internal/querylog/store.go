package querylog

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const storeSchema = `
CREATE TABLE IF NOT EXISTS query_logs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    target_name  TEXT     NOT NULL,
    source_type  TEXT     NOT NULL,
    query_time   DATETIME NOT NULL,
    duration_ms  INTEGER  NOT NULL,
    db_name      TEXT,
    table_names  TEXT,
    query_text   TEXT,
    read_rows    INTEGER,
    read_bytes   INTEGER,
    memory_bytes INTEGER,
    is_error     INTEGER  NOT NULL DEFAULT 0,
    error_msg    TEXT,
    collected_at DATETIME NOT NULL,
    batch_id     INTEGER
);
CREATE INDEX IF NOT EXISTS idx_query_logs_target_time
    ON query_logs(target_name, query_time DESC);
CREATE INDEX IF NOT EXISTS idx_query_logs_batch
    ON query_logs(target_name, batch_id);
`

// Store 管理 SQLite 中查询日志的读写。
type Store struct {
	db *sql.DB
}

// openStore 在已有的 *sql.DB 上初始化 query_logs 表并返回 Store。
func openStore(db *sql.DB) (*Store, error) {
	if _, err := db.Exec(storeSchema); err != nil {
		return nil, fmt.Errorf("query_log store init: %w", err)
	}
	return &Store{db: db}, nil
}

// truncateTarget 删除指定 target 的全部查询日志，用于快照式数据源（如 pg_stat_statements）
// 在每次采集前以最新快照替换旧数据，防止无限累积。
func (s *Store) truncateTarget(ctx context.Context, targetName string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM query_logs WHERE target_name = ?`, targetName)
	return err
}

func (s *Store) nextBatchID(ctx context.Context, targetName string) (int, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(batch_id), 0) + 1 FROM query_logs WHERE target_name = ?`,
		targetName,
	)
	var next int
	return next, row.Scan(&next)
}

func (s *Store) writeBatch(ctx context.Context, targetName, sourceType string, entries []QueryEntry, collectedAt time.Time, batchID int) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO query_logs
			(target_name, source_type, query_time, duration_ms, db_name, table_names,
			 query_text, read_rows, read_bytes, memory_bytes, is_error, error_msg, collected_at, batch_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare insert: %w", err)
	}
	defer stmt.Close()

	for _, e := range entries {
		isError := 0
		if e.IsError {
			isError = 1
		}
		if _, err := stmt.ExecContext(ctx,
			targetName, sourceType,
			e.QueryTime.UTC().Format(time.RFC3339),
			e.DurationMS, e.DBName, e.TableNames,
			e.QueryText, e.ReadRows, e.ReadBytes, e.MemoryBytes,
			isError, e.ErrorMsg,
			collectedAt.UTC().Format(time.RFC3339),
			batchID,
		); err != nil {
			return fmt.Errorf("insert query_log: %w", err)
		}
	}
	return tx.Commit()
}
