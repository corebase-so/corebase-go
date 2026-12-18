package corebase_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corebase "github.com/corebase-so/corebase-go"
	"github.com/corebase-so/corebase-go/auth"
	"github.com/corebase-so/corebase-go/postgrest"
	"github.com/corebase-so/corebase-go/storage"
)

type seen struct {
	method string
	path   string
	query  url.Values
	header http.Header
	body   string
}

// server answers every request with fn and records what it saw.
func server(t *testing.T, fn func(w http.ResponseWriter, r *http.Request)) (*corebase.Client, *[]seen) {
	t.Helper()
	var got []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = append(got, seen{r.Method, r.URL.EscapedPath(), r.URL.Query(), r.Header.Clone(), string(b)})
		r.Body = io.NopCloser(strings.NewReader(string(b)))
		fn(w, r)
	}))
	t.Cleanup(srv.Close)
	c, err := corebase.NewClient(srv.URL, "anon-key")
	if err != nil {
		t.Fatal(err)
	}
	return c, &got
}

func TestNewClientChecksItsArguments(t *testing.T) {
	for _, tc := range []struct{ url, key string }{{"", "k"}, {"https://x.corebase.so", ""}, {"x.corebase.so", "k"}} {
		if _, err := corebase.NewClient(tc.url, tc.key); err == nil {
			t.Errorf("NewClient(%q, %q): no error", tc.url, tc.key)
		}
	}
}

func TestSelectBuildsThePostgRESTQuery(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "0-1/42")
		w.Write([]byte(`[{"id":1,"title":"a"},{"id":2,"title":"b"}]`))
	})
	var rows []struct {
		ID    int    `json:"id"`
		Title string `json:"title"`
	}
	res, err := c.From("todos").
		Select("id, title,  author:authors(name)", postgrest.SelectOptions{Count: "exact"}).
		Eq("done", false).
		In("status", []string{"a", "b c", "d,e"}).
		Contains("tags", []string{"x", "y"}).
		Is("deleted_at", nil).
		Or("priority.gt.3,title.ilike.*x*").
		Order("priority", &postgrest.OrderOptions{Descending: true}).
		Order("id", nil).
		Range(0, 9).
		ExecuteTo(context.Background(), &rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[1].Title != "b" || res.Count == nil || *res.Count != 42 {
		t.Fatalf("rows %+v count %v", rows, res.Count)
	}
	s := (*got)[0]
	want := map[string]string{
		"select":     "id,title,author:authors(name)",
		"done":       "eq.false",
		"status":     `in.(a,"b c","d,e")`,
		"tags":       "cs.{x,y}",
		"deleted_at": "is.null",
		"or":         "(priority.gt.3,title.ilike.*x*)",
		"order":      "priority.desc.nullslast,id.asc.nullslast",
		"offset":     "0",
		"limit":      "10",
	}
	for k, v := range want {
		if s.query.Get(k) != v {
			t.Errorf("%s = %q, want %q", k, s.query.Get(k), v)
		}
	}
	if s.method != "GET" || s.path != "/rest/v1/todos" {
		t.Errorf("%s %s", s.method, s.path)
	}
	if s.header.Get("apikey") != "anon-key" || s.header.Get("Authorization") != "Bearer anon-key" {
		t.Errorf("keys: %v", s.header)
	}
	if s.header.Get("Prefer") != "count=exact" {
		t.Errorf("Prefer = %q", s.header.Get("Prefer"))
	}
	if !strings.HasPrefix(s.header.Get("X-Client-Info"), "corebase-go/") {
		t.Errorf("X-Client-Info = %q", s.header.Get("X-Client-Info"))
	}
}

func TestBuildersCanBeReused(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`[]`)) })
	base := c.From("todos").Select("*").Eq("done", false)
	base.Eq("id", 1).Execute(context.Background())
	base.Eq("id", 2).Execute(context.Background())
	if a, b := (*got)[0].query["id"], (*got)[1].query["id"]; len(a) != 1 || len(b) != 1 || a[0] != "eq.1" || b[0] != "eq.2" {
		t.Fatalf("ids %v %v", a, b)
	}
}

func TestInsertManyNamesColumnsAndReturnsRows(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(201)
		w.Write([]byte(`[{"id":1}]`))
	})
	rows := []map[string]any{{"title": "a"}, {"title": "b", "done": true}}
	if _, err := c.From("todos").Insert(rows).Select("id").Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	s := (*got)[0]
	if s.method != "POST" || s.query.Get("columns") != `"title","done"` || s.query.Get("select") != "id" {
		t.Fatalf("%s %v", s.method, s.query)
	}
	if p := s.header.Get("Prefer"); p != "missing=default,return=representation" {
		t.Fatalf("Prefer = %q", p)
	}
	if s.header.Get("Content-Type") != "application/json" || !strings.Contains(s.body, `"done":true`) {
		t.Fatalf("body %s", s.body)
	}
}

func TestUpsertUpdateDelete(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	ctx := context.Background()
	c.From("credits").Upsert(map[string]any{"user_id": "u", "balance": 1}, postgrest.UpsertOptions{OnConflict: "user_id"}).Execute(ctx)
	c.From("todos").Update(map[string]any{"done": true}).Eq("id", 3).Execute(ctx)
	c.From("todos").Delete().Lt("priority", 0).Execute(ctx)
	if s := (*got)[0]; s.header.Get("Prefer") != "resolution=merge-duplicates" || s.query.Get("on_conflict") != "user_id" {
		t.Errorf("upsert: %v %v", s.header.Get("Prefer"), s.query)
	}
	if s := (*got)[1]; s.method != "PATCH" || s.query.Get("id") != "eq.3" {
		t.Errorf("update: %s %v", s.method, s.query)
	}
	if s := (*got)[2]; s.method != "DELETE" || s.query.Get("priority") != "lt.0" {
		t.Errorf("delete: %s %v", s.method, s.query)
	}
}

func TestErrorsComeBackTyped(t *testing.T) {
	c, _ := server(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		w.Write([]byte(`{"code":"P0001","message":"not enough credits","details":null,"hint":"top up first"}`))
	})
	_, err := c.RPC("fail_on_purpose", nil).Execute(context.Background())
	var pe *postgrest.Error
	if !errors.As(err, &pe) || pe.Code != "P0001" || pe.Hint != "top up first" || pe.Status != 400 {
		t.Fatalf("err = %#v", err)
	}
}

func TestMaybeSingle(t *testing.T) {
	body := `[]`
	c, _ := server(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })
	q := c.From("todos").Select("*").Eq("id", 9).MaybeSingle()
	res, err := q.Execute(context.Background())
	if err != nil || string(res.Data) != "null" {
		t.Fatalf("none: %s %v", res.Data, err)
	}
	body = `[{"id":9}]`
	res, _ = q.Execute(context.Background())
	if string(res.Data) != `{"id":9}` {
		t.Fatalf("one: %s", res.Data)
	}
	body = `[{"id":9},{"id":10}]`
	if _, err := q.Execute(context.Background()); err == nil {
		t.Fatal("two rows: no error")
	}
}

func TestRPCInAnotherSchema(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`3`)) })
	var n int
	if _, err := c.Schema("api").RPC("add_numbers", map[string]int{"a": 1, "b": 2}).ExecuteTo(context.Background(), &n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	s := (*got)[0]
	if s.method != "POST" || s.path != "/rest/v1/rpc/add_numbers" || s.body != `{"a":1,"b":2}` || s.header.Get("Content-Profile") != "api" {
		t.Fatalf("%s %s %s %v", s.method, s.path, s.body, s.header)
	}
}

func TestWithAccessTokenActsAsTheUser(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`[]`)) })
	user := c.WithAccessToken("user-jwt")
	user.From("todos").Select("*").Execute(context.Background())
	c.From("todos").Select("*").Execute(context.Background())
	if a := (*got)[0].header.Get("Authorization"); a != "Bearer user-jwt" {
		t.Errorf("user: %q", a)
	}
	if a := (*got)[1].header.Get("Authorization"); a != "Bearer anon-key" {
		t.Errorf("key: %q", a)
	}
	if k := (*got)[0].header.Get("apikey"); k != "anon-key" {
		t.Errorf("apikey %q", k)
	}
}

func TestWithSessionRenewsBeforeExpiry(t *testing.T) {
	var refreshes atomic.Int32
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/auth/v1/token" {
			refreshes.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"access_token": "fresh", "refresh_token": "r2",
				"expires_at": time.Now().Add(time.Hour).Unix(), "expires_in": 3600})
			return
		}
		w.Write([]byte(`[]`))
	})
	var stored *auth.Session
	user := c.WithSession(&auth.Session{AccessToken: "old", RefreshToken: "r1", ExpiresAt: time.Now().Add(10 * time.Second).Unix()},
		func(s *auth.Session) { stored = s })
	ctx := context.Background()
	user.From("todos").Select("*").Execute(ctx)
	user.From("todos").Select("*").Execute(ctx)
	if refreshes.Load() != 1 || stored == nil || stored.RefreshToken != "r2" || user.Session().AccessToken != "fresh" {
		t.Fatalf("refreshes %d stored %+v", refreshes.Load(), stored)
	}
	tok := (*got)[0]
	if tok.query.Get("grant_type") != "refresh_token" || !strings.Contains(tok.body, `"r1"`) || tok.header.Get("Authorization") != "Bearer anon-key" {
		t.Fatalf("refresh request: %v %s %v", tok.query, tok.body, tok.header)
	}
	for _, s := range (*got)[1:] {
		if s.header.Get("Authorization") != "Bearer fresh" {
			t.Fatalf("after refresh: %q", s.header.Get("Authorization"))
		}
	}
}

func TestAuthSignUpAndErrors(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/auth/v1/signup":
			w.Write([]byte(`{"access_token":"a","refresh_token":"r","expires_at":1,"user":{"id":"u1","email":"x@example.com"}}`))
		default:
			w.WriteHeader(400)
			w.Write([]byte(`{"code":400,"error_code":"invalid_credentials","msg":"Invalid login credentials"}`))
		}
	})
	ctx := context.Background()
	res, err := c.Auth.SignUp(ctx, auth.SignUpParams{Email: "x@example.com", Password: "pw123456", Data: map[string]any{"name": "X"}, RedirectTo: "https://app/cb"})
	if err != nil || res.Session == nil || res.User.ID != "u1" {
		t.Fatalf("%+v %v", res, err)
	}
	if (*got)[0].query.Get("redirect_to") != "https://app/cb" || !strings.Contains((*got)[0].body, `"name":"X"`) {
		t.Fatalf("signup request %v %s", (*got)[0].query, (*got)[0].body)
	}
	_, err = c.Auth.SignInWithPassword(ctx, "x@example.com", "wrong")
	var ae *auth.Error
	if !errors.As(err, &ae) || ae.Code != "invalid_credentials" || ae.Status != 400 {
		t.Fatalf("%#v", err)
	}
}

func TestAuthOAuthURLUsesPKCE(t *testing.T) {
	c, _ := server(t, func(w http.ResponseWriter, r *http.Request) {})
	u, verifier, err := c.Auth.OAuthURL("google", &auth.OAuthOptions{RedirectTo: "https://app/cb"})
	if err != nil || verifier == "" {
		t.Fatal(err)
	}
	p, _ := url.Parse(u)
	if p.Path != "/auth/v1/authorize" || p.Query().Get("provider") != "google" || p.Query().Get("code_challenge_method") != "s256" || p.Query().Get("code_challenge") == "" {
		t.Fatal(u)
	}
}

func TestAdminListUsersReadsPages(t *testing.T) {
	c, _ := server(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "120")
		w.Header().Set("Link", `</admin/users?page=3&per_page=50>; rel="next", </admin/users?page=3&per_page=50>; rel="last"`)
		w.Write([]byte(`{"users":[{"id":"a"}],"aud":"authenticated"}`))
	})
	p, err := c.Auth.Admin().ListUsers(context.Background(), 2, 50)
	if err != nil || p.Total != 120 || p.NextPage != 3 || p.LastPage != 3 || len(p.Users) != 1 {
		t.Fatalf("%+v %v", p, err)
	}
}

func TestStorageUploadAndAddresses(t *testing.T) {
	c, got := server(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/storage/v1/object/sign/"):
			w.Write([]byte(`{"signedURL":"/object/sign/avatars/a b.png?token=t"}`))
		default:
			w.Write([]byte(`{"Id":"id1","Key":"avatars/u1/a b.png"}`))
		}
	})
	ctx := context.Background()
	files := c.Storage.From("avatars")
	up, err := files.Upload(ctx, "u1/a b.png", strings.NewReader("PNG"), &storage.FileOptions{ContentType: "image/png", Upsert: true, Metadata: map[string]any{"by": "test"}})
	if err != nil || up.Key != "avatars/u1/a b.png" || up.Path != "u1/a b.png" {
		t.Fatalf("%+v %v", up, err)
	}
	s := (*got)[0]
	if s.method != "POST" || s.path != "/storage/v1/object/avatars/u1/a%20b.png" || s.body != "PNG" {
		t.Fatalf("%s %s %q", s.method, s.path, s.body)
	}
	if s.header.Get("Content-Type") != "image/png" || s.header.Get("x-upsert") != "true" || s.header.Get("Cache-Control") != "max-age=3600" || s.header.Get("x-metadata") == "" {
		t.Fatalf("headers %v", s.header)
	}
	signed, err := files.CreateSignedURL(ctx, "a b.png", time.Minute, &storage.SignedURLOptions{Download: true})
	if err != nil || !strings.HasSuffix(signed, "/storage/v1/object/sign/avatars/a b.png?token=t&download=") {
		t.Fatalf("%s %v", signed, err)
	}
	if !strings.Contains((*got)[1].body, `"expiresIn":60`) {
		t.Fatalf("sign body %s", (*got)[1].body)
	}
	if pub := files.PublicURL("u1/a.png", nil); !strings.HasSuffix(pub, "/storage/v1/object/public/avatars/u1/a.png") {
		t.Fatal(pub)
	}
}

func TestStorageErrors(t *testing.T) {
	c, _ := server(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
		w.Write([]byte(`{"statusCode":"404","error":"not_found","message":"Object not found"}`))
	})
	_, err := c.Storage.From("b").DownloadBytes(context.Background(), "nope.txt")
	var se *storage.Error
	if !errors.As(err, &se) || se.Status != 404 || se.Code != "not_found" {
		t.Fatalf("%#v", err)
	}
	ok, err := c.Storage.From("b").Exists(context.Background(), "nope.txt")
	if ok || err != nil {
		t.Fatal(ok, err)
	}
}
