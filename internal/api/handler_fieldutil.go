package api

import (
	"context"
	"net/http"
	"time"
)

func (s *Server) handleFieldUtil(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	target := q.Get("target")
	if target == "" {
		writeError(w, http.StatusBadRequest, "target is required")
		return
	}

	dbFilter := q.Get("db")
	tableFilter := q.Get("table")
	ctx := r.Context()

	batchID, err := s.latestFieldStatBatchID(ctx, target)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if batchID == 0 {
		writeJSON(w, http.StatusOK, map[string]any{
			"target_name": target,
			"captured_at": nil,
			"stats":       []any{},
		})
		return
	}

	stats, capturedAt, err := s.queryFieldStats(ctx, target, batchID, dbFilter, tableFilter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"target_name": target,
		"captured_at": capturedAt,
		"stats":       stats,
	})
}

type fieldStatRow struct {
	DBName     string    `json:"db_name"`
	TableName  string    `json:"table_name"`
	FieldName  string    `json:"field_name"`
	FieldType  string    `json:"field_type"`
	TotalCount int64     `json:"total_count"`
	NullCount  int64     `json:"null_count"`
	EmptyCount int64     `json:"empty_count"`
	UtilRate   float64   `json:"util_rate"`
	CapturedAt time.Time `json:"captured_at"`
}

func (s *Server) queryFieldStats(ctx context.Context, target string, batchID int, dbFilter, tableFilter string) ([]fieldStatRow, time.Time, error) {
	query := `SELECT db_name, table_name, field_name, field_type,
	                 total_count, null_count, empty_count, util_rate, captured_at
	          FROM field_stats
	          WHERE target_name = ? AND batch_id = ?`
	args := []any{target, batchID}

	if dbFilter != "" {
		query += ` AND db_name = ?`
		args = append(args, dbFilter)
	}
	if tableFilter != "" {
		query += ` AND table_name = ?`
		args = append(args, tableFilter)
	}
	query += ` ORDER BY util_rate ASC, db_name, table_name, field_name`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer rows.Close()

	var stats []fieldStatRow
	var capturedAt time.Time
	for rows.Next() {
		var row fieldStatRow
		var tsStr string
		if err := rows.Scan(
			&row.DBName, &row.TableName, &row.FieldName, &row.FieldType,
			&row.TotalCount, &row.NullCount, &row.EmptyCount, &row.UtilRate, &tsStr,
		); err != nil {
			return nil, time.Time{}, err
		}
		row.CapturedAt, _ = time.Parse(time.RFC3339, tsStr)
		if capturedAt.IsZero() {
			capturedAt = row.CapturedAt
		}
		stats = append(stats, row)
	}
	if stats == nil {
		stats = []fieldStatRow{}
	}
	return stats, capturedAt, rows.Err()
}

func (s *Server) latestFieldStatBatchID(ctx context.Context, target string) (int, error) {
	var id int
	err := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(batch_id), 0) FROM field_stats WHERE target_name = ?`, target,
	).Scan(&id)
	return id, err
}

func (s *Server) handleFieldUtilCollect(w http.ResponseWriter, r *http.Request) {
	if err := s.jobs.Trigger("field_util"); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "triggered"})
}
