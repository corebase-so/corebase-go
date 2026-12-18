// Package httpc is what the Corebase clients share to talk to a project:
// its address, the API key, the caller's token and the HTTP client.
package httpc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Version is the SDK's version, sent in X-Client-Info.
const Version = "0.1.0"

// TokenFunc returns the bearer token of the caller: a user's access token,
// or "" to act with the API key alone.
type TokenFunc func(ctx context.Context) (string, error)

// Config says where a client sends its requests and as whom.
type Config struct {
	// BaseURL is the service's root, such as https://<ref>.corebase.so/rest/v1.
	BaseURL string
	// Key is the project's API key (anon or service_role).
	Key string
	// Token, when set and not empty, is sent as the bearer in place of Key.
	Token TokenFunc
	// Header is sent with every request.
	Header http.Header
	HTTP   *http.Client
}

// With returns a copy of c with another base URL.
func (c *Config) With(base string) *Config {
	cp := *c
	cp.BaseURL = base
	return &cp
}

// Client returns the HTTP client to use.
func (c *Config) Client() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

// Bearer returns the token requests carry: the caller's, or the API key.
func (c *Config) Bearer(ctx context.Context) (string, error) {
	if c.Token != nil {
		t, err := c.Token(ctx)
		if err != nil {
			return "", err
		}
		if t != "" {
			return t, nil
		}
	}
	return c.Key, nil
}

// URL joins the base URL, a path and a query.
func (c *Config) URL(path string, query url.Values) string {
	u := strings.TrimRight(c.BaseURL, "/")
	if path != "" {
		u += "/" + strings.TrimLeft(path, "/")
	}
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

// NewRequest builds a request with the API key, the bearer token and the
// shared headers set. bearer overrides the token when not empty.
func (c *Config) NewRequest(ctx context.Context, method, rawURL string, body io.Reader, bearer string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, err
	}
	for k, vs := range c.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if c.Key != "" {
		req.Header.Set("apikey", c.Key)
	}
	if bearer == "" {
		if bearer, err = c.Bearer(ctx); err != nil {
			return nil, err
		}
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if req.Header.Get("X-Client-Info") == "" {
		req.Header.Set("X-Client-Info", "corebase-go/"+Version)
	}
	return req, nil
}

// JSONBody encodes v, or returns nil for a nil v.
func JSONBody(v any) (io.Reader, error) {
	if v == nil {
		return nil, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(b), nil
}

// ReadAll reads a response body, at most limit bytes when limit > 0.
func ReadAll(r io.Reader, limit int64) ([]byte, error) {
	if limit > 0 {
		r = io.LimitReader(r, limit)
	}
	return io.ReadAll(r)
}

// Cloner copies a header map, nil included.
func Clone(h http.Header) http.Header {
	if h == nil {
		return http.Header{}
	}
	return h.Clone()
}
