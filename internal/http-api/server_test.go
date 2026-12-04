
package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
)

func TestGetJobHandler(t *testing.T) {
	server := NewServer()

	job, err := jobs.NewJob(
		json.RawMessage(`{"task":"test-job"}`),
	)
	if err != nil {
		t.Fatal(err)
	}

	server.store.Save(job)

	request := httptest.NewRequest(
		http.MethodGet,
		"/jobs/"+job.ID,
		nil,
	)

	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf(
			"expected status 200, got %d",
			response.Code,
		)
	}

	var result jobs.Job

	if err := json.NewDecoder(
		response.Body,
	).Decode(&result); err != nil {
		t.Fatal(err)
	}

	if result.ID != job.ID {
		t.Errorf(
			"expected job ID %s, got %s",
			job.ID,
			result.ID,
		)
	}
}

func TestGetMissingJob(t *testing.T) {
	server := NewServer()

	request := httptest.NewRequest(
		http.MethodGet,
		"/jobs/unknown",
		nil,
	)

	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusNotFound {
		t.Errorf(
			"expected status 404, got %d",
			response.Code,
		)
	}
}
