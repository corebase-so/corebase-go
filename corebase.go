// Package corebase is the Go client of a Corebase project: its database
// through the REST API, Auth, Storage and Realtime.
//
//	client, err := corebase.NewClient("https://<ref>.corebase.so", os.Getenv("COREBASE_ANON_KEY"))
//
//	var todos []Todo
//	_, err = client.From("todos").Select("*").Eq("done", false).ExecuteTo(ctx, &todos)
//
// The client acts with its API key: the anon key gets what row level
// security lets anyone have, the service_role key (on servers only) gets
// everything. To act for a signed-in user, so their rows are theirs, use
// WithSession or WithAccessToken, which return a client for that user:
//
//	session, err := client.Auth.SignInWithPassword(ctx, email, password)
//	user := client.WithSession(session, nil)
//	_, err = user.From("todos").Insert(Todo{Title: "milk"}).Execute(ctx)
//
// A Client is safe for use by many goroutines.
package corebase

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/corebase-so/corebase-go/auth"
	"github.com/corebase-so/corebase-go/internal/httpc"
	"github.com/corebase-so/corebase-go/postgrest"
	"github.com/corebase-so/corebase-go/realtime"
	"github.com/corebase-so/corebase-go/storage"
)

// Version is this SDK's version.
const Version = httpc.Version

// Client is a project's client.
type Client struct {
	// Auth signs users up and in, and manages them (Admin, with the
	// service_role key).
	Auth *auth.Client
	// Storage keeps the project's files.
	Storage *storage.Client

	url      string
	key      string
	opts     options
	token    httpc.TokenFunc
	session  *auth.SessionSource
	rest     *postgrest.Client
	rtOnce   sync.Once
	realtime *realtime.Client
}

type options struct {
	httpClient *http.Client
	header     http.Header
	schema     string
	onRealtime func(error)
}

// Option configures a Client.
type Option func(*options)

// WithHTTPClient sends the client's requests with hc (timeouts, proxies,
// transports).
func WithHTTPClient(hc *http.Client) Option { return func(o *options) { o.httpClient = hc } }

// WithHeader sends a header with every request.
func WithHeader(key, value string) Option {
	return func(o *options) {
		if o.header == nil {
			o.header = http.Header{}
		}
		o.header.Set(key, value)
	}
}

// WithSchema makes From and RPC use another schema than public. The schema
// must be one the project exposes.
func WithSchema(schema string) Option { return func(o *options) { o.schema = schema } }

// WithRealtimeErrors is told when the Realtime connection breaks or a
// channel cannot be joined again, while the client keeps trying.
func WithRealtimeErrors(fn func(error)) Option { return func(o *options) { o.onRealtime = fn } }

// NewClient returns a client of the project at projectURL
// (https://<ref>.corebase.so, or the project's own domain) with an API key
// from the project's dashboard.
func NewClient(projectURL, key string, opts ...Option) (*Client, error) {
	projectURL = strings.TrimRight(strings.TrimSpace(projectURL), "/")
	if projectURL == "" {
		return nil, errors.New("corebase: the project URL is needed")
	}
	if key == "" {
		return nil, errors.New("corebase: the API key is needed")
	}
	u, err := url.Parse(projectURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("corebase: the project URL must be an http(s) address, such as https://<ref>.corebase.so")
	}
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	c := &Client{url: projectURL, key: key, opts: o}
	c.build()
	return c, nil
}

// build makes the service clients for c's key and token.
func (c *Client) build() {
	base := &httpc.Config{Key: c.key, Token: c.token, Header: c.opts.header, HTTP: c.opts.httpClient}
	c.rest = postgrest.New(base.With(c.url+"/rest/v1"), c.opts.schema)
	c.Storage = storage.New(base.With(c.url + "/storage/v1"))
	// Auth's own calls carry the token they are given; its client keeps
	// the key alone.
	authCfg := base.With(c.url + "/auth/v1")
	authCfg.Token = nil
	c.Auth = auth.New(authCfg)
}

// URL is the project's address.
func (c *Client) URL() string { return c.url }

// derive returns a copy of c acting with another token.
func (c *Client) derive(token httpc.TokenFunc, session *auth.SessionSource) *Client {
	d := &Client{url: c.url, key: c.key, opts: c.opts, token: token, session: session}
	d.build()
	return d
}

// WithAccessToken returns a client acting as the user the access token
// belongs to, such as the token a request to your server brought. It is
// not renewed: for that, WithSession.
func (c *Client) WithAccessToken(accessToken string) *Client {
	return c.derive(func(context.Context) (string, error) { return accessToken, nil }, nil)
}

// WithSession returns a client acting as the signed-in user, renewing the
// session with its refresh token before the access token expires.
// onChange, when not nil, is called with every renewed session so the
// program can keep it.
func (c *Client) WithSession(s *auth.Session, onChange func(*auth.Session)) *Client {
	src := c.Auth.NewSessionSource(s, onChange)
	return c.derive(src.Token, src)
}

// Session is the session of a client from WithSession, as last renewed; nil
// for other clients.
func (c *Client) Session() *auth.Session {
	if c.session == nil {
		return nil
	}
	return c.session.Session()
}

// From starts a query on a table or view.
func (c *Client) From(table string) *postgrest.QueryBuilder { return c.rest.From(table) }

// RPC calls a database function with args (a struct or map, or nil).
func (c *Client) RPC(fn string, args any) *postgrest.Builder { return c.rest.RPC(fn, args) }

// Schema returns the REST API of another schema.
func (c *Client) Schema(name string) *postgrest.Client { return c.rest.Schema(name) }

// Realtime returns the client's Realtime connection, opened by the first
// channel that subscribes. Close it when done.
func (c *Client) Realtime() *realtime.Client {
	c.rtOnce.Do(func() {
		c.realtime = realtime.New(realtime.Options{
			URL:        c.url,
			Key:        c.key,
			Token:      c.token,
			HTTPClient: c.opts.httpClient,
			Header:     c.opts.header,
			OnError:    c.opts.onRealtime,
		})
	})
	return c.realtime
}
