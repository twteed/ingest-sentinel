package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServerEndpoints(t *testing.T) {
	reg := NewRegistry()
	m := New(reg)
	m.EventsIn.Add(3)
	m.EventsOut.WithLabelValues("dlq").Inc()
	m.Rejects.WithLabelValues("missing_field").Inc()
	m.PSI.WithLabelValues("trip_distance").Set(0.42)
	m.ValidationLatency.Observe(2e-5)

	var health Health
	srv := httptest.NewServer(NewServer("", reg, &health).Handler)
	defer srv.Close()

	get := func(path string) (int, string) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body)
	}

	if code, _ := get("/healthz"); code != http.StatusServiceUnavailable {
		t.Errorf("/healthz before ready = %d, want 503", code)
	}
	health.SetHealthy(true)
	if code, _ := get("/healthz"); code != http.StatusOK {
		t.Errorf("/healthz when ready = %d, want 200", code)
	}

	code, body := get("/metrics")
	if code != http.StatusOK {
		t.Fatalf("/metrics = %d", code)
	}
	for _, want := range []string{
		"sentinel_events_in_total 3",
		`sentinel_events_out_total{destination="dlq"} 1`,
		`sentinel_rejects_total{reason="missing_field"} 1`,
		`sentinel_psi{field="trip_distance"} 0.42`,
		"sentinel_validation_duration_seconds_count 1",
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}
