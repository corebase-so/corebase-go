package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestPercent(t *testing.T) {
	j := &Job{Status: "running", Phase: "copying_data", RowsEstimate: 100, RowsDone: 50}
	// connecting 2 + planning 5 + creating_schema 8 + half of 65, of 95.
	if p := Percent(j); p != 50 {
		t.Fatalf("Percent = %d", p)
	}
	if p := Percent(&Job{Status: "succeeded"}); p != 100 {
		t.Fatalf("succeeded = %d", p)
	}
	if p := Percent(&Job{Status: "running", Phase: "committing"}); p != 97 {
		t.Fatalf("committing = %d", p)
	}
}

func TestFromPostgresChecksInTheBackgroundAndFollows(t *testing.T) {
	var reads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(401)
			return
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /migrate/v1/checks":
			var in map[string]any
			json.NewDecoder(r.Body).Decode(&in)
			if in["source"] != "postgres://src" || in["options"].(map[string]any)["sample_rows"] != 10.0 {
				t.Errorf("check request %v", in)
			}
			w.WriteHeader(202)
			w.Write([]byte(`{"id":"c1","status":"running"}`))
		case "GET /migrate/v1/checks/c1":
			w.Write([]byte(`{"id":"c1","status":"done","report":{"ready":true,"blockers":[],"warnings":[],"tables":[{"name":"t","rows_estimate":5}]}}`))
		case "POST /migrate/v1/jobs":
			w.Write([]byte(`{"id":"j1","status":"running","phase":"connecting","options":{"sample_rows":10}}`))
		case "GET /migrate/v1/jobs/j1":
			if reads.Add(1) < 2 {
				w.Write([]byte(`{"id":"j1","status":"running","phase":"copying_data","rows_estimate":10,"rows_done":5,"options":{"sample_rows":10}}`))
				return
			}
			w.Write([]byte(`{"id":"j1","status":"succeeded","phase":"done"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var checked *Report
	var percents []int
	job, err := FromPostgres(context.Background(), Target{URL: srv.URL, Token: "tok"}, "postgres://src", &Options{
		SampleRows:   10,
		PollInterval: 10 * time.Millisecond,
		OnCheck:      func(r *Report) { checked = r },
		OnProgress:   func(_ *Job, p int) { percents = append(percents, p) },
	})
	if err != nil || job.Status != "succeeded" {
		t.Fatalf("%+v %v", job, err)
	}
	if checked == nil || len(checked.Tables) != 1 {
		t.Fatalf("report %+v", checked)
	}
	if len(percents) < 3 || percents[len(percents)-1] != 100 {
		t.Fatalf("progress %v", percents)
	}
}

func TestCheckFallsBackOnOldProjects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/migrate/v1/check" {
			w.Write([]byte(`{"ready":false,"blockers":[{"code":"x","message":"too old"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	_, err := FromPostgres(context.Background(), Target{URL: srv.URL, Token: "t"}, "postgres://src", nil)
	var me *Error
	if !errors.As(err, &me) || me.Code != "blocked" || me.Report == nil {
		t.Fatalf("%#v", err)
	}
}

func TestRefusedToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(401) }))
	defer srv.Close()
	_, err := Get(context.Background(), Target{URL: srv.URL, Token: "t"}, "")
	var me *Error
	if !errors.As(err, &me) || me.Code != "unauthorized" {
		t.Fatalf("%#v", err)
	}
}
