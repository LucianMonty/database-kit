package api

import (
	"context"
	"net/http"
	"strconv"
	"time"
)

func (s *Server) handleQueryLog(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	target := q.Get("target")
	if target == "" {
		writeError(w, http.StatusBadRequest, "target is required")
		return
	}

	sinceHours := 24
	if v := q.Get("since_hours"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			sinceHours = n
		}
	}

	limit := 50
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}

	offset := 0
	if v := q.Get("offset"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			offset = n
		}
	}

	since := time.Now().UTC().Add(-time.Duration(sinceHours) * time.Hour)
	ctx := r.Context()

	total, err := s.queryLogCount(ctx, target, since)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	entries, err := s.queryLogEntries(ctx, target, since, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"target_name": target,
		"entries":     entries,
		"total":       total,
		"limit":       limit,
		"offset":      offset,
		"since_hours": sinceHours,
	})
}

type queryLogEntry struct {
	QueryTime   time.Time `json:"query_time"`
	DurationMS  int64     `json:"duration_ms"`
	DBName      string    `json:"db_name"`
	TableNames  string    `json:"table_names"`
	QueryText   string    `json:"query_text"`
	ReadRows    int64     `json:"read_rows"`
	ReadBytes   int64     `json:"read_bytes"`
	MemoryBytes int64     `json:"memory_bytes"`
	IsError     bool      `json:"is_error"`
	ErrorMsg    string    `json:"error_msg,omitempty"`
}

func (s *Server) queryLogCount(ctx context.Context, target string, since time.Time) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM query_logs WHERE target_name = ? AND query_time >= ?`,
		target, since.Format(time.RFC3339),
	).Scan(&n)
	return n, err
}

func (s *Server) queryLogEntries(ctx context.Context, target string, since time.Time, limit, offset int) ([]queryLogEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT query_time, duration_ms, db_name, table_names, query_text,
		       read_rows, read_bytes, memory_bytes, is_error, error_msg
		FROM query_logs
		WHERE target_name = ? AND query_time >= ?
		ORDER BY query_time DESC
		LIMIT ? OFFSET ?`,
		target, since.Format(time.RFC3339), limit, offset,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries := make([]queryLogEntry, 0, limit)
	for rows.Next() {
		var e queryLogEntry
		var tsStr string
		var isErr int
		if err := rows.Scan(
			&tsStr, &e.DurationMS, &e.DBName, &e.TableNames, &e.QueryText,
			&e.ReadRows, &e.ReadBytes, &e.MemoryBytes, &isErr, &e.ErrorMsg,
		); err != nil {
			return nil, err
		}
		e.QueryTime, _ = time.Parse(time.RFC3339, tsStr)
		e.IsError = isErr != 0
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

func (s *Server) handleQueryLogCollect(w http.ResponseWriter, r *http.Request) {
	if err := s.jobs.Trigger("query_log"); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "triggered"})
}
