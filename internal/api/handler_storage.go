package api

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"database-kit/internal/monitor/report"
	"database-kit/internal/monitor/store"
)

type targetInfo struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

func (s *Server) handleTargets(w http.ResponseWriter, r *http.Request) {
	infos := make([]targetInfo, 0, len(s.cfg.Targets))
	for _, t := range s.cfg.Targets {
		infos = append(infos, targetInfo{Name: t.Name, Type: t.Type})
	}
	writeJSON(w, http.StatusOK, map[string]any{"targets": infos})
}

type batchInfo struct {
	BatchID    *int      `json:"batch_id"`
	CapturedAt time.Time `json:"captured_at"`
	Count      int       `json:"count"`
}

func (s *Server) handleStorageSnapshots(w http.ResponseWriter, r *http.Request) {
	target := r.URL.Query().Get("target")
	if target == "" {
		writeError(w, http.StatusBadRequest, "target is required")
		return
	}
	entries, err := s.st.ListSnapshotTimes(r.Context(), target)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	batches := make([]batchInfo, 0, len(entries))
	for _, e := range entries {
		batches = append(batches, batchInfo{BatchID: e.BatchID, CapturedAt: e.CapturedAt, Count: e.Count})
	}
	writeJSON(w, http.StatusOK, map[string]any{"batches": batches})
}

func (s *Server) handleStorageReport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	target := q.Get("target")
	if target == "" {
		writeError(w, http.StatusBadRequest, "target is required")
		return
	}

	sortBy := q.Get("sort_by")
	if sortBy == "" {
		sortBy = string(report.SortByRawBytes)
	}
	sortOrder := q.Get("sort_order")
	if sortOrder == "" {
		sortOrder = string(report.SortDesc)
	}

	validSort := false
	for _, f := range report.ValidSortFields {
		if report.SortField(sortBy) == f {
			validSort = true
			break
		}
	}
	if !validSort {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid sort_by %q", sortBy))
		return
	}
	sortOpts := report.SortOptions{By: report.SortField(sortBy), Order: report.SortOrder(sortOrder)}

	var fromBatch, toBatch *int
	if v := q.Get("from_batch"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid from_batch")
			return
		}
		fromBatch = &n
	}
	if v := q.Get("to_batch"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid to_batch")
			return
		}
		toBatch = &n
	}

	ctx := r.Context()

	// Resolve which "to" batch to display
	effectiveBatch := toBatch
	if effectiveBatch == nil {
		id, err := s.latestSnapshotBatchID(ctx, target)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if id == 0 {
			writeJSON(w, http.StatusOK, map[string]any{
				"target_name": target,
				"source_type": "",
				"captured_at": nil,
				"rows":        []any{},
			})
			return
		}
		effectiveBatch = &id
	}

	sourceType, capturedAt, metrics, err := s.st.QueryBatchByID(ctx, target, *effectiveBatch)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if capturedAt.IsZero() {
		writeError(w, http.StatusNotFound, fmt.Sprintf("batch %d not found", *effectiveBatch))
		return
	}

	// Resolve baseline for delta calculation
	var prevAt time.Time
	if fromBatch != nil {
		_, prevAt, _, _ = s.st.QueryBatchByID(ctx, target, *fromBatch)
	} else if len(metrics) > 0 {
		m0 := metrics[0]
		if snap, _ := s.st.QueryPrev(ctx, target, m0.DBName, m0.TableName, capturedAt); snap != nil {
			prevAt = snap.CapturedAt
		}
	}

	rep := report.Build(target, sourceType, capturedAt, metrics,
		func(dbName, tableName string) *store.Snapshot {
			if prevAt.IsZero() {
				return nil
			}
			snap, _ := s.st.QueryAt(ctx, target, dbName, tableName, prevAt)
			return snap
		},
	)
	rep.Sort(sortOpts)
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleStorageCollect(w http.ResponseWriter, r *http.Request) {
	if err := s.jobs.Trigger("storage"); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "triggered"})
}

func (s *Server) latestSnapshotBatchID(ctx context.Context, target string) (int, error) {
	var id int
	err := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(batch_id), 0) FROM snapshots WHERE target_name = ?`, target,
	).Scan(&id)
	return id, err
}
