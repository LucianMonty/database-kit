package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"

	"database-kit/internal/monitor/config"
	"database-kit/internal/monitor/store"
	"database-kit/internal/web"
)

// Server is the HTTP API + web UI server.
type Server struct {
	cfg  *config.Config
	st   *store.Store
	db   *sql.DB
	jobs *JobScheduler
	mux  *http.ServeMux
}

// NewServer creates and wires up the server.
func NewServer(cfg *config.Config, st *store.Store) *Server {
	s := &Server{
		cfg: cfg,
		st:  st,
		db:  st.DB(),
		mux: http.NewServeMux(),
	}
	s.jobs = newJobScheduler(cfg, st)
	s.registerRoutes()
	return s
}

// StartJobs starts the background collection jobs.
func (s *Server) StartJobs(ctx context.Context) {
	s.jobs.Start(ctx)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /api/targets", s.handleTargets)
	s.mux.HandleFunc("GET /api/storage/snapshots", s.handleStorageSnapshots)
	s.mux.HandleFunc("GET /api/storage/report", s.handleStorageReport)
	s.mux.HandleFunc("POST /api/storage/collect", s.handleStorageCollect)
	s.mux.HandleFunc("GET /api/querylog", s.handleQueryLog)
	s.mux.HandleFunc("POST /api/querylog/collect", s.handleQueryLogCollect)
	s.mux.HandleFunc("GET /api/fieldutil", s.handleFieldUtil)
	s.mux.HandleFunc("POST /api/fieldutil/collect", s.handleFieldUtilCollect)
	s.mux.HandleFunc("GET /api/optimize/tables", s.handleOptimizeTables)
	s.mux.HandleFunc("POST /api/optimize/run", s.handleOptimizeRun)
	s.mux.HandleFunc("GET /api/jobs", s.handleJobsStatus)
	s.mux.HandleFunc("POST /api/jobs/{name}/trigger", s.handleJobTrigger)
	s.mux.Handle("/", http.FileServer(http.FS(web.StaticFS)))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
