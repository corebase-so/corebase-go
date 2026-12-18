// Package migrate moves an existing Postgres database, a Supabase
// project's above all, into a Corebase project.
//
// The project's server does the work: it connects to the source itself,
// copies the schema, the rows and the users inside one transaction (a
// migration that fails leaves the project as it was), and reports how far
// it has come. These functions start it and follow it. They need the
// project's address and a migration token, made on the project's dashboard
// (Database → Migrate data → SDK); the project's API keys cannot start a
// migration.
//
// A migration does not depend on the program that started it: when that
// program ends, or loses its connection, the migration goes on in the
// project, and Follow takes it up again from anywhere.
//
//	job, err := migrate.FromPostgres(ctx, migrate.Target{URL: url, Token: token}, source,
//		&migrate.Options{OnProgress: func(j *migrate.Job, pct int) { log.Println(pct, j.Phase) }})
package migrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Target is where to migrate into.
type Target struct {
	// URL is the project's address, https://<ref>.corebase.so.
	URL string
	// Token is a migration token from the project's dashboard.
	Token string
	// HTTPClient: nil is http.DefaultClient.
	HTTPClient *http.Client
}

// Options say what to migrate and how to follow it.
type Options struct {
	// SkipAuth leaves auth.users and auth.identities behind.
	SkipAuth bool
	// SampleRows copies at most this many rows of each table, plus every
	// row they refer to, so the copy keeps all its foreign keys. 0 is all.
	SampleRows int
	// Schemas: only these of the source's own schemas; empty is all.
	Schemas []string
	// Incremental brings a project migrated before up to date with the
	// source, just before switching over: only rows added, changed or
	// deleted in the source since are written, and the source is the truth.
	Incremental bool

	// SkipCheck starts without checking first. By default FromPostgres
	// checks and stops on anything that would stop the migration.
	SkipCheck bool
	// OnCheck is called with the check's report before the migration starts.
	OnCheck func(*Report)
	// OnProgress is called every time the job is read while it runs.
	OnProgress func(job *Job, percent int)
	// PollInterval is how often the job is read; 0 is one second.
	PollInterval time.Duration
}

func (o *Options) wire() map[string]any {
	out := map[string]any{}
	if o == nil {
		return out
	}
	if o.SkipAuth {
		out["auth"] = false
	}
	if o.SampleRows > 0 {
		out["sample_rows"] = o.SampleRows
	}
	if len(o.Schemas) > 0 {
		out["schemas"] = o.Schemas
	}
	if o.Incremental {
		out["incremental"] = true
	}
	return out
}

// Note is a blocker or warning of a check.
type Note struct {
	Code    string   `json:"code"`
	Message string   `json:"message"`
	Objects []string `json:"objects,omitempty"`
	Count   int64    `json:"count,omitempty"`
}

// Capacity says whether the project's server can take the data, worked
// out before anything is copied; numbers are zero where they could not be
// measured.
type Capacity struct {
	DataBytes            int64 `json:"data_bytes"`
	IndexBytes           int64 `json:"index_bytes"`
	WorkBytes            int64 `json:"work_bytes"`
	NeededBytes          int64 `json:"needed_bytes"`
	DiskBytes            int64 `json:"disk_bytes"`
	FreeBytes            int64 `json:"free_bytes"`
	MemoryBytes          int64 `json:"memory_bytes"`
	CPUs                 int   `json:"cpus"`
	Fits                 bool  `json:"fits"`
	RecommendedDiskBytes int64 `json:"recommended_disk_bytes,omitempty"`
}

// Report is what a migration from the source would do.
type Report struct {
	Source struct {
		Address   string `json:"address"`
		Version   string `json:"version"`
		Database  string `json:"database"`
		SizeBytes int64  `json:"size_bytes"`
		Supabase  bool   `json:"supabase"`
	} `json:"source"`
	Schemas []string `json:"schemas"`
	Tables  []struct {
		Schema       string `json:"schema"`
		Name         string `json:"name"`
		RowsEstimate int64  `json:"rows_estimate"`
		Bytes        int64  `json:"bytes"`
	} `json:"tables"`
	Auth struct {
		Present    bool  `json:"present"`
		Users      int64 `json:"users"`
		Identities int64 `json:"identities"`
		Migrate    bool  `json:"migrate"`
	} `json:"auth"`
	Objects     int       `json:"objects"`
	SampleRows  int       `json:"sample_rows"`
	Incremental bool      `json:"incremental"`
	Capacity    *Capacity `json:"capacity,omitempty"`
	Blockers    []Note    `json:"blockers"`
	Warnings    []Note    `json:"warnings"`
	Ready       bool      `json:"ready"`
	// Raw is the whole report as the project sent it.
	Raw json.RawMessage `json:"-"`
}

// Failure is why a migration failed or could not start.
type Failure struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Detail    string `json:"detail,omitempty"`
	Hint      string `json:"hint,omitempty"`
	Object    string `json:"object,omitempty"`
	Statement string `json:"statement,omitempty"`
	Blockers  []Note `json:"blockers,omitempty"`
}

// Job is a migration running or done in the project.
type Job struct {
	ID string `json:"id"`
	// Status is "running", "succeeded", "failed" or "canceled".
	Status       string     `json:"status"`
	Phase        string     `json:"phase"`
	Source       string     `json:"source"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	Attempt      int        `json:"attempt,omitempty"`
	Retries      int        `json:"retries,omitempty"`
	ObjectsTotal int        `json:"objects_total"`
	ObjectsPre   int        `json:"objects_pre"`
	ObjectsDone  int        `json:"objects_done"`
	TablesTotal  int        `json:"tables_total"`
	TablesDone   int        `json:"tables_done"`
	RowsEstimate int64      `json:"rows_estimate"`
	RowsDone     int64      `json:"rows_done"`
	BytesDone    int64      `json:"bytes_done"`
	Current      string     `json:"current,omitempty"`
	Tables       []struct {
		Name    string `json:"name"`
		Rows    int64  `json:"rows"`
		MS      int64  `json:"ms"`
		Removed int64  `json:"removed,omitempty"`
	} `json:"tables"`
	TablesChanged int64 `json:"tables_changed,omitempty"`
	RowsInserted  int64 `json:"rows_inserted,omitempty"`
	RowsUpdated   int64 `json:"rows_updated,omitempty"`
	RowsDeleted   int64 `json:"rows_deleted,omitempty"`
	Log           []struct {
		At   string `json:"at"`
		Text string `json:"text"`
	} `json:"log"`
	Error   *Failure `json:"error,omitempty"`
	Options struct {
		Auth        *bool    `json:"auth,omitempty"`
		SampleRows  int      `json:"sample_rows,omitempty"`
		Schemas     []string `json:"schemas,omitempty"`
		Incremental bool     `json:"incremental,omitempty"`
	} `json:"options"`
}

// Error is a migration that failed, was canceled, or could not start.
type Error struct {
	Failure
	// Job, when one was started.
	Job *Job
	// Report, when the check stopped it.
	Report *Report
}

func (e *Error) Error() string { return "migrate: " + e.Message }

var errNeedsUpdate = Failure{
	Code: "needs_update",
	Message: "this project runs a version without incremental migration (it came in 0.6.0); update the project first " +
		"(Project Settings → General → Update project), then migrate again",
}

// call sends a request to the project's migration API.
func (t Target) call(ctx context.Context, method, path string, body, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(t.URL, "/")+"/migrate/v1/"+path, r)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+t.Token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	hc := t.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		if res.StatusCode == http.StatusUnauthorized {
			return &Error{Failure: Failure{Code: "unauthorized",
				Message: "the migration token was refused: make a new one on the project dashboard (Database → Migrate data → SDK)"}}
		}
		var f Failure
		if json.Unmarshal(data, &f) != nil || f.Message == "" {
			f = Failure{Code: "failed", Message: fmt.Sprintf("the project answered %d", res.StatusCode)}
		}
		if res.StatusCode == http.StatusNotFound && f.Code == "failed" {
			f.Code = "not_found"
		}
		return &Error{Failure: f}
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

type checkView struct {
	ID      string          `json:"id"`
	Status  string          `json:"status"`
	Report  json.RawMessage `json:"report,omitempty"`
	Refusal *Failure        `json:"refusal,omitempty"`
}

// Check works out what a migration from source would do, and changes
// nothing. It runs on the project's server in the background, so a source
// far away, slow to read, does not hit a request's time limit.
func Check(ctx context.Context, t Target, source string, opts *Options) (*Report, error) {
	body := map[string]any{"source": source, "options": opts.wire()}
	var view checkView
	err := t.call(ctx, http.MethodPost, "checks", body, &view)
	var raw json.RawMessage
	var me *Error
	switch {
	case errors.As(err, &me) && me.Code == "not_found":
		// A project from before background checks (0.6.1): ask and wait.
		if err := t.call(ctx, http.MethodPost, "check", body, &raw); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	default:
		for view.Status == "running" {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Second):
			}
			if err := t.call(ctx, http.MethodGet, "checks/"+url.PathEscape(view.ID), nil, &view); err != nil {
				return nil, err
			}
		}
		if view.Status != "done" {
			f := Failure{Code: "failed", Message: "the check failed"}
			if view.Refusal != nil {
				f = *view.Refusal
			}
			return nil, &Error{Failure: f}
		}
		raw = view.Report
	}
	var report Report
	if err := json.Unmarshal(raw, &report); err != nil {
		return nil, err
	}
	report.Raw = raw
	if opts != nil && opts.Incremental && !report.Incremental {
		return nil, &Error{Failure: errNeedsUpdate, Report: &report}
	}
	return &report, nil
}

// Start starts a migration and returns at once; follow it with Get or Follow.
func Start(ctx context.Context, t Target, source string, opts *Options) (*Job, error) {
	var job Job
	if err := t.call(ctx, http.MethodPost, "jobs", map[string]any{"source": source, "options": opts.wire()}, &job); err != nil {
		return nil, err
	}
	if opts != nil && opts.Incremental && !job.Options.Incremental {
		// An older project started a full migration in its place: stop it.
		Cancel(context.WithoutCancel(ctx), t, job.ID)
		return nil, &Error{Failure: errNeedsUpdate, Job: &job}
	}
	return &job, nil
}

// Get reads a job; "latest" (or "") is the project's last one.
func Get(ctx context.Context, t Target, id string) (*Job, error) {
	if id == "" {
		id = "latest"
	}
	var job Job
	if err := t.call(ctx, http.MethodGet, "jobs/"+url.PathEscape(id), nil, &job); err != nil {
		return nil, err
	}
	return &job, nil
}

// Cancel stops a running job. Its transaction is rolled back: the project
// stays as it was.
func Cancel(ctx context.Context, t Target, id string) (*Job, error) {
	var job Job
	if err := t.call(ctx, http.MethodPost, "jobs/"+url.PathEscape(id)+"/cancel", nil, &job); err != nil {
		return nil, err
	}
	return &job, nil
}

// outOfReachAfter: reading the job may fail while the migration is doing
// fine (this program's network, the project's API restarting). Reads are
// tried again for this long before the job is given up as out of reach.
var outOfReachAfter = 10 * time.Minute

// passing says a failed read says nothing about the migration: the network,
// or a gateway answering in place of the project.
func passing(err error) bool {
	var me *Error
	return !errors.As(err, &me) || me.Code == "failed"
}

// follow reads job until it is over or ctx is done; it returns the job as
// last read.
func follow(ctx context.Context, t Target, job *Job, opts *Options) (*Job, error) {
	every := time.Second
	var onProgress func(*Job, int)
	if opts != nil {
		if opts.PollInterval > 0 {
			every = opts.PollInterval
		}
		onProgress = opts.OnProgress
	}
	if onProgress != nil {
		onProgress(job, Percent(job))
	}
	var failingSince time.Time
	for job.Status == "running" {
		select {
		case <-ctx.Done():
			return job, ctx.Err()
		case <-time.After(every):
		}
		next, err := Get(ctx, t, job.ID)
		if err != nil {
			if ctx.Err() != nil {
				return job, ctx.Err()
			}
			if !passing(err) {
				return job, err
			}
			if failingSince.IsZero() {
				failingSince = time.Now()
			}
			if time.Since(failingSince) > outOfReachAfter {
				return job, &Error{Job: job, Failure: Failure{Code: "out_of_reach",
					Message: "the project has not answered for ten minutes. The migration runs on its server and may well be going on: " +
						"follow it again (migrate.Follow), or look at the project dashboard"}}
			}
			continue
		}
		failingSince = time.Time{}
		job = next
		if onProgress != nil {
			onProgress(job, Percent(job))
		}
	}
	return job, nil
}

func finished(job *Job, report *Report) (*Job, error) {
	if job.Status != "succeeded" && job.Status != "running" {
		f := Failure{Code: job.Status, Message: "the migration " + job.Status}
		if job.Error != nil {
			f = *job.Error
		}
		return job, &Error{Failure: f, Job: job, Report: report}
	}
	return job, nil
}

// Follow follows a migration started before ("latest" or "" for the
// project's last one) until it is over. It returns an *Error when the
// migration failed or was canceled. When ctx is done it stops following and
// returns the job as it is, still running, with ctx's error: the migration
// itself goes on.
func Follow(ctx context.Context, t Target, id string, opts *Options) (*Job, error) {
	job, err := Get(ctx, t, id)
	if err != nil {
		return nil, err
	}
	job, err = follow(ctx, t, job, opts)
	if err != nil {
		return job, err
	}
	return finished(job, nil)
}

// FromPostgres migrates the database at source (postgres://user:password@
// host:5432/postgres) into the project and waits until it is done. Unless
// opts.SkipCheck, it checks first and returns an *Error with code "blocked"
// when the check finds a problem. When ctx is canceled the migration is
// canceled too, and rolled back.
//
// The migration runs on the project's server: if this program ends before
// it is done, it goes on all the same, and Follow takes it up again.
func FromPostgres(ctx context.Context, t Target, source string, opts *Options) (*Job, error) {
	if opts == nil {
		opts = &Options{}
	}
	var report *Report
	if !opts.SkipCheck {
		r, err := Check(ctx, t, source, opts)
		if err != nil {
			return nil, err
		}
		report = r
		if opts.OnCheck != nil {
			opts.OnCheck(r)
		}
		if !r.Ready {
			msg := "the check found a problem"
			if len(r.Blockers) > 0 {
				msg = r.Blockers[0].Message
			}
			return nil, &Error{Report: r, Failure: Failure{Code: "blocked", Message: "the migration cannot start: " + msg, Blockers: r.Blockers}}
		}
	}
	job, err := Start(ctx, t, source, opts)
	if err != nil {
		return nil, err
	}
	last, err := follow(ctx, t, job, opts)
	if err != nil && ctx.Err() != nil {
		// Canceled by the caller: cancel the migration, then see it stop.
		bg := context.WithoutCancel(ctx)
		Cancel(bg, t, job.ID)
		stopCtx, stop := context.WithTimeout(bg, time.Minute)
		defer stop()
		if j, ferr := follow(stopCtx, t, last, &Options{PollInterval: opts.PollInterval}); ferr == nil {
			last = j
		}
		if last.Status == "running" {
			return last, err
		}
		return finished(last, report)
	}
	if err != nil {
		return last, err
	}
	return finished(last, report)
}

type phase struct {
	id     string
	weight float64
}

// The phases of a job, in order, and how much of the whole each one is.
var phases = []phase{
	{"connecting", 2}, {"planning", 5}, {"creating_schema", 8}, {"choosing_rows", 5},
	{"copying_data", 65}, {"creating_indexes", 10}, {"finishing", 3}, {"committing", 2},
}

// The phases of an incremental migration; the two that create things are
// gone through only when the source's schema has gained something.
var incrementalPhases = []phase{
	{"connecting", 2}, {"planning", 3}, {"creating_schema", 5}, {"comparing", 35},
	{"copying_data", 50}, {"creating_indexes", 5}, {"finishing", 7}, {"committing", 3},
}

// Percent is how far a job has come, 0 to 100.
func Percent(job *Job) int {
	if job.Status == "succeeded" {
		return 100
	}
	var list []phase
	if job.Options.Incremental {
		for _, p := range incrementalPhases {
			if job.ObjectsTotal > 0 || (p.id != "creating_schema" && p.id != "creating_indexes") {
				list = append(list, p)
			}
		}
	} else {
		for _, p := range phases {
			if p.id != "choosing_rows" || job.Options.SampleRows > 0 {
				list = append(list, p)
			}
		}
	}
	var total, done float64
	for _, p := range list {
		total += p.weight
	}
	ratio := func(a, b float64) float64 {
		if b > 0 {
			return a / b
		}
		return 0
	}
	for _, p := range list {
		if p.id == job.Phase {
			var inside float64
			switch {
			case p.id == "comparing":
				inside = ratio(float64(job.TablesDone), float64(job.TablesTotal))
			case p.id == "copying_data" && job.Options.Incremental:
				inside = ratio(float64(job.RowsDone), float64(job.RowsEstimate))
			case p.id == "copying_data":
				if job.RowsEstimate > 0 {
					inside = ratio(float64(job.RowsDone), float64(job.RowsEstimate))
				} else {
					inside = ratio(float64(job.TablesDone), float64(job.TablesTotal))
				}
			case p.id == "creating_schema":
				inside = ratio(float64(job.ObjectsDone), float64(job.ObjectsPre))
			case p.id == "creating_indexes":
				inside = ratio(float64(job.ObjectsDone-job.ObjectsPre), float64(job.ObjectsTotal-job.ObjectsPre))
			}
			done += p.weight * max(0, min(1, inside))
			break
		}
		done += p.weight
	}
	return max(0, min(99, int(done/total*100)))
}
