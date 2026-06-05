package fieldutil

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const storeSchema = `
CREATE TABLE IF NOT EXISTS field_stats (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    target_name  TEXT    NOT NULL,
    db_name      TEXT    NOT NULL,
    table_name   TEXT    NOT NULL,
    field_name   TEXT    NOT NULL,
    field_type   TEXT,
    total_count  INTEGER NOT NULL,
    null_count   INTEGER NOT NULL DEFAULT 0,
    empty_count  INTEGER NOT NULL DEFAULT 0,
    util_rate    REAL    NOT NULL,
    captured_at  DATETIME NOT NULL,
    batch_id     INTEGER
);
CREATE INDEX IF NOT EXISTS idx_field_stats_target
    ON field_stats(target_name, captured_at DESC);
CREATE INDEX IF NOT EXISTS idx_field_stats_batch
    ON field_stats(target_name, batch_id);
`

// fuStore 管理 SQLite 中字段利用率统计数据的读写（包内私有，由 Runner 持有）。
type fuStore struct {
	db *sql.DB
}

func openFUStore(db *sql.DB) (*fuStore, error) {
	if _, err := db.Exec(storeSchema); err != nil {
		return nil, fmt.Errorf("field_util store init: %w", err)
	}
	return &fuStore{db: db}, nil
}

func (s *fuStore) nextBatchID(ctx context.Context, targetName string) (int, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(batch_id), 0) + 1 FROM field_stats WHERE target_name = ?`,
		targetName,
	)
	var next int
	return next, row.Scan(&next)
}

func (s *fuStore) writeBatch(ctx context.Context, targetName string, stats []FieldStat, capturedAt time.Time, batchID int) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO field_stats
			(target_name, db_name, table_name, field_name, field_type,
			 total_count, null_count, empty_count, util_rate, captured_at, batch_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare insert: %w", err)
	}
	defer stmt.Close()

	for _, st := range stats {
		if _, err := stmt.ExecContext(ctx,
			targetName, st.DBName, st.TableName, st.FieldName, st.FieldType,
			st.TotalCount, st.NullCount, st.EmptyCount, st.UtilRate,
			capturedAt.UTC().Format(time.RFC3339),
			batchID,
		); err != nil {
			return fmt.Errorf("insert field_stat %s.%s.%s: %w", st.DBName, st.TableName, st.FieldName, err)
		}
	}
	return tx.Commit()
}
