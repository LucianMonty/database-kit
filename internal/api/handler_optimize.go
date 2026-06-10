package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"database-kit/internal/monitor/config"
	"database-kit/internal/optimize"
)

func (s *Server) handleOptimizeTables(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	target := q.Get("target")
	if target == "" {
		writeError(w, http.StatusBadRequest, "target is required")
		return
	}

	var dbFilters []string
	if raw := q.Get("db"); raw != "" {
		for _, d := range strings.Split(raw, ",") {
			if d = strings.TrimSpace(d); d != "" {
				dbFilters = append(dbFilters, d)
			}
		}
	}

	t := s.findTarget(target)
	if t == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("target %q not found", target))
		return
	}

	ctx := r.Context()
	opt, cleanup, err := makeOptimizer(ctx, t)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("connect: %v", err))
		return
	}
	defer cleanup()

	tables, err := opt.Tables(ctx, dbFilters)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	type tableRow struct {
		DB    string `json:"db"`
		Table string `json:"table"`
	}
	result := make([]tableRow, 0, len(tables))
	for _, tb := range tables {
		result = append(result, tableRow{DB: tb[0], Table: tb[1]})
	}
	writeJSON(w, http.StatusOK, map[string]any{"tables": result})
}

type optimizeRequest struct {
	Target string      `json:"target"`
	Tables [][2]string `json:"tables"`
}

func (s *Server) handleOptimizeRun(w http.ResponseWriter, r *http.Request) {
	var req optimizeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.Target == "" {
		writeError(w, http.StatusBadRequest, "target is required")
		return
	}
	if len(req.Tables) == 0 {
		writeError(w, http.StatusBadRequest, "tables list is empty")
		return
	}

	t := s.findTarget(req.Target)
	if t == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("target %q not found", req.Target))
		return
	}

	ctx := r.Context()
	opt, cleanup, err := makeOptimizer(ctx, t)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("connect: %v", err))
		return
	}
	defer cleanup()

	type resultRow struct {
		DB         string `json:"db"`
		Table      string `json:"table"`
		DurationMS int64  `json:"duration_ms"`
		Error      string `json:"error,omitempty"`
	}

	results := make([]resultRow, 0, len(req.Tables))
	for _, pair := range req.Tables {
		db, table := pair[0], pair[1]
		if !t.IsDBAllowed(db) {
			results = append(results, resultRow{DB: db, Table: table, Error: fmt.Sprintf("schema %q is not allowed by target config", db)})
			continue
		}
		dur, optErr := opt.Optimize(ctx, db, table)
		row := resultRow{DB: db, Table: table, DurationMS: dur.Milliseconds()}
		if optErr != nil {
			row.Error = optErr.Error()
		}
		results = append(results, row)
	}

	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}

func (s *Server) handleJobsStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"jobs": s.jobs.Statuses()})
}

func (s *Server) handleJobTrigger(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.jobs.Trigger(name); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "triggered"})
}

func (s *Server) findTarget(name string) *config.Target {
	for i := range s.cfg.Targets {
		if s.cfg.Targets[i].Name == name {
			return &s.cfg.Targets[i]
		}
	}
	return nil
}

func makeOptimizer(ctx context.Context, t *config.Target) (optimize.Optimizer, func(), error) {
	switch t.Type {
	case "clickhouse":
		o, cleanup, err := optimize.NewCHOptimizer(ctx, t)
		return o, cleanup, err
	case "mongodb":
		o, cleanup, err := optimize.NewMongoOptimizer(ctx, t)
		return o, cleanup, err
	case "postgres":
		o, cleanup, err := optimize.NewPGOptimizer(ctx, t)
		return o, cleanup, err
	default:
		return nil, func() {}, fmt.Errorf("unsupported target type %q for optimize", t.Type)
	}
}
