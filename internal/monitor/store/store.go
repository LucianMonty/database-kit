package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"database-kit/internal/monitor/collector"

	_ "modernc.org/sqlite"
)

// schemaBase 创建表和不依赖 batch_id 的索引（对新旧数据库均安全）。
const schemaBase = `
CREATE TABLE IF NOT EXISTS snapshots (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    target_name  TEXT    NOT NULL,
    source_type  TEXT    NOT NULL,
    db_name      TEXT    NOT NULL,
    table_name   TEXT    NOT NULL,
    row_count    INTEGER,
    disk_bytes   INTEGER,
    raw_bytes    INTEGER,
    index_bytes  INTEGER,
    free_bytes   INTEGER,
    captured_at  DATETIME NOT NULL,
    batch_id     INTEGER
);
CREATE INDEX IF NOT EXISTS idx_snapshots_prev
    ON snapshots(target_name, db_name, table_name, captured_at DESC);
`

const alterAddBatchID = `ALTER TABLE snapshots ADD COLUMN batch_id INTEGER`

const schemaBatchIndex = `
CREATE INDEX IF NOT EXISTS idx_snapshots_batch
    ON snapshots(target_name, batch_id);
`

// Snapshot 是从 SQLite 读出的一条快照记录。
type Snapshot struct {
	RowCount   int64
	DiskBytes  int64
	RawBytes   int64
	IndexBytes *int64
	FreeBytes  *int64
	CapturedAt time.Time
}

// Store 管理 SQLite 快照的读写。
type Store struct {
	db *sql.DB
}

// Open 打开 SQLite 文件并返回 Store。
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	s := &Store{db: db}
	if err := s.Init(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close 关闭底层数据库连接。
func (s *Store) Close() error {
	return s.db.Close()
}

// DB 返回底层 *sql.DB，仅供测试使用。
func (s *Store) DB() *sql.DB {
	return s.db
}

// Init 创建表和索引（幂等）；对已有数据库文件幂等追加 batch_id 列和对应索引。
func (s *Store) Init() error {
	// 1. 创建基础表结构（不含 batch_id 索引，避免对旧 DB 报错）
	if _, err := s.db.Exec(schemaBase); err != nil {
		return fmt.Errorf("store init: %w", err)
	}
	// 2. 幂等添加 batch_id 列（新建 DB 时列已在 CREATE TABLE 中，ALTER 会报 duplicate，忽略即可）
	if _, err := s.db.Exec(alterAddBatchID); err != nil {
		// 列已存在：SQLite 返回 "duplicate column name: batch_id"，属于预期错误，忽略
		_ = err
	}
	// 3. 创建 batch_id 索引（列现在一定存在）
	if _, err := s.db.Exec(schemaBatchIndex); err != nil {
		return fmt.Errorf("store init batch index: %w", err)
	}
	return nil
}

// NextBatchID 返回指定 target 的下一个批次号（当前最大值 +1，无记录时返回 1）。
// 调用方应在同一事务外调用，然后将结果传给 WriteBatch。
func (s *Store) NextBatchID(ctx context.Context, targetName string) (int, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(batch_id), 0) + 1 FROM snapshots WHERE target_name = ?`,
		targetName,
	)
	var next int
	if err := row.Scan(&next); err != nil {
		return 0, fmt.Errorf("next batch id: %w", err)
	}
	return next, nil
}

// WriteBatch 在单次事务中批量写入快照，batchID 由调用方通过 NextBatchID 预先获取。
func (s *Store) WriteBatch(ctx context.Context, targetName, sourceType string, metrics []collector.TableMetric, capturedAt time.Time, batchID int) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO snapshots
			(target_name, source_type, db_name, table_name, row_count, disk_bytes, raw_bytes, index_bytes, free_bytes, captured_at, batch_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare insert: %w", err)
	}
	defer stmt.Close()

	for _, m := range metrics {
		if _, err := stmt.ExecContext(ctx,
			targetName, sourceType, m.DBName, m.TableName,
			m.RowCount, m.DiskBytes, m.RawBytes,
			m.IndexBytes, m.FreeBytes,
			capturedAt.UTC().Format(time.RFC3339),
			batchID,
		); err != nil {
			return fmt.Errorf("insert snapshot %s.%s: %w", m.DBName, m.TableName, err)
		}
	}
	return tx.Commit()
}

// QueryBatchByID 返回指定 target 某批次号的所有行。
// 批次不存在时返回零值且 err 为 nil。
func (s *Store) QueryBatchByID(ctx context.Context, targetName string, batchID int) (sourceType string, capturedAt time.Time, metrics []collector.TableMetric, err error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT source_type, db_name, table_name, row_count, disk_bytes, raw_bytes, index_bytes, free_bytes, captured_at
		FROM snapshots
		WHERE target_name = ? AND batch_id = ?`,
		targetName, batchID,
	)
	if err != nil {
		return "", time.Time{}, nil, fmt.Errorf("query batch by id: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var m collector.TableMetric
		var st, tsStr string
		if err = rows.Scan(&st, &m.DBName, &m.TableName, &m.RowCount, &m.DiskBytes, &m.RawBytes, &m.IndexBytes, &m.FreeBytes, &tsStr); err != nil {
			return "", time.Time{}, nil, fmt.Errorf("scan batch row: %w", err)
		}
		if sourceType == "" {
			sourceType = st
			capturedAt, err = time.Parse(time.RFC3339, tsStr)
			if err != nil {
				return "", time.Time{}, nil, fmt.Errorf("parse captured_at: %w", err)
			}
		}
		metrics = append(metrics, m)
	}
	return sourceType, capturedAt, metrics, rows.Err()
}

// SnapshotTimeEntry 表示一个快照批次的时间戳、记录数及批次号。
// BatchID 为 nil 表示旧数据（迁移前写入，无 batch_id）。
type SnapshotTimeEntry struct {
	CapturedAt time.Time
	Count      int
	BatchID    *int
}

// ListSnapshotTimes 返回指定 target 的所有快照批次（按 batch_id 降序，NULL 排最后），含时间戳和记录数。
// 无记录时返回空切片。
func (s *Store) ListSnapshotTimes(ctx context.Context, targetName string) ([]SnapshotTimeEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT captured_at, COUNT(*) AS cnt, batch_id
		FROM snapshots
		WHERE target_name = ?
		GROUP BY batch_id, captured_at
		ORDER BY batch_id DESC NULLS LAST`,
		targetName,
	)
	if err != nil {
		return nil, fmt.Errorf("list snapshot times: %w", err)
	}
	defer rows.Close()

	var entries []SnapshotTimeEntry
	for rows.Next() {
		var e SnapshotTimeEntry
		var ts string
		var batchID sql.NullInt64
		if err := rows.Scan(&ts, &e.Count, &batchID); err != nil {
			return nil, fmt.Errorf("scan snapshot time: %w", err)
		}
		e.CapturedAt, err = time.Parse(time.RFC3339, ts)
		if err != nil {
			return nil, fmt.Errorf("parse captured_at %q: %w", ts, err)
		}
		if batchID.Valid {
			id := int(batchID.Int64)
			e.BatchID = &id
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// QueryAt 返回指定 target+表 在 at 时刻（含）最近的一条快照，无记录时返回 (nil, nil)。
func (s *Store) QueryAt(ctx context.Context, targetName, dbName, tableName string, at time.Time) (*Snapshot, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT row_count, disk_bytes, raw_bytes, index_bytes, free_bytes, captured_at
		FROM snapshots
		WHERE target_name = ? AND db_name = ? AND table_name = ?
		  AND captured_at <= ?
		ORDER BY captured_at DESC
		LIMIT 1`,
		targetName, dbName, tableName,
		at.UTC().Format(time.RFC3339),
	)

	var snap Snapshot
	var capturedAtStr string
	err := row.Scan(
		&snap.RowCount, &snap.DiskBytes, &snap.RawBytes,
		&snap.IndexBytes, &snap.FreeBytes, &capturedAtStr,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query at: %w", err)
	}
	snap.CapturedAt, err = time.Parse(time.RFC3339, capturedAtStr)
	if err != nil {
		return nil, fmt.Errorf("parse captured_at: %w", err)
	}
	return &snap, nil
}

// QueryPrev 返回指定 target+表 的上次快照，无记录时返回 (nil, nil)。
func (s *Store) QueryPrev(ctx context.Context, targetName, dbName, tableName string, before time.Time) (*Snapshot, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT row_count, disk_bytes, raw_bytes, index_bytes, free_bytes, captured_at
		FROM snapshots
		WHERE target_name = ? AND db_name = ? AND table_name = ?
		  AND captured_at < ?
		ORDER BY captured_at DESC
		LIMIT 1`,
		targetName, dbName, tableName,
		before.UTC().Format(time.RFC3339),
	)

	var snap Snapshot
	var capturedAtStr string
	err := row.Scan(
		&snap.RowCount, &snap.DiskBytes, &snap.RawBytes,
		&snap.IndexBytes, &snap.FreeBytes, &capturedAtStr,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query prev: %w", err)
	}
	snap.CapturedAt, err = time.Parse(time.RFC3339, capturedAtStr)
	if err != nil {
		return nil, fmt.Errorf("parse captured_at: %w", err)
	}
	return &snap, nil
}
