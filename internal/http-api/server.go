package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
	"github.com/thiruvishagan10/forgequeue/internal/queue"
)

type Server struct {
	mux   *http.ServeMux
	store *jobs.Store
	queue *queue.Queue
}

func NewServer() *Server {
	return NewServerWithDependencies(
		jobs.NewStore(),
		queue.New(),
	)
}

func NewServerWithDependencies(
	store *jobs.Store,
	q *queue.Queue,
) *Server {
	s := &Server{
		mux:   http.NewServeMux(),
		store: store,
		queue: q,
	}

	s.registerRoutes()

	return s
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /health", s.healthHandler)
	s.mux.HandleFunc("POST /jobs", s.createJobHandler)
	s.mux.HandleFunc("GET /jobs/{id}", s.getJobHandler)
}

func (s *Server) healthHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	response := map[string]string{
		"status":  "healthy",
		"service": "ForgeQueue",
	}

	json.NewEncoder(w).Encode(response)
}

func (s *Server) createJobHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	var request struct {
		Payload json.RawMessage `json:"payload"`
	}

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Invalid JSON request",
		})
		return
	}

	payload := bytes.TrimSpace(request.Payload)

	if len(payload) == 0 || payload[0] != '{' || !json.Valid(payload) {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Payload must be a valid JSON object",
		})
		return
	}

	job, err := jobs.NewJob(payload)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "could not create job",
		})
		return
	}

	s.store.Save(job)
	s.queue.Enqueue(job)

	writeJSON(w, http.StatusAccepted, job)
}

func writeJSON(
	w http.ResponseWriter,
	status int,
	data any,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	json.NewEncoder(w).Encode(data)
}

func (s *Server) getJobHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	id := r.PathValue("id")

	job, exists := s.store.Get(id)

	if !exists {

		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "Job not found",
		})
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func (s *Server) Handler() http.Handler {
	return s.mux
}
