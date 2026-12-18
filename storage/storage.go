// Package storage keeps a project's files (/storage/v1): buckets, and the
// files in them, with row level security on storage.objects deciding who
// may do what.
//
//	f, _ := os.Open("avatar.png")
//	_, err := client.Storage.From("avatars").Upload(ctx, "u1/avatar.png", f,
//		&storage.FileOptions{ContentType: "image/png", Upsert: true})
package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/corebase-so/corebase-go/internal/httpc"
)

// Client is the Storage API of a project.
type Client struct {
	cfg *httpc.Config
}

// New returns a client of the Storage API at cfg.BaseURL (…/storage/v1).
func New(cfg *httpc.Config) *Client { return &Client{cfg: cfg} }

// Error is an error answered by Storage.
type Error struct {
	Status  int
	Code    string `json:"error"`
	Message string `json:"message"`
}

func (e *Error) Error() string {
	if e.Code != "" && e.Code != e.Message {
		return "storage: " + e.Code + ": " + e.Message
	}
	return "storage: " + e.Message
}

// request sends a request and returns the response, an *Error when the
// status is not a success. The caller closes the body.
func (c *Client) request(ctx context.Context, method, path string, query url.Values, body io.Reader, header http.Header) (*http.Response, error) {
	req, err := c.cfg.NewRequest(ctx, method, c.cfg.URL(path, query), body, "")
	if err != nil {
		return nil, err
	}
	for k, vs := range header {
		req.Header[k] = vs
	}
	res, err := c.cfg.Client().Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		defer res.Body.Close()
		data, _ := httpc.ReadAll(res.Body, 64<<10)
		e := &Error{Status: res.StatusCode}
		if json.Unmarshal(data, e) != nil || e.Message == "" {
			e.Message = strings.TrimSpace(string(data))
			if e.Message == "" {
				e.Message = res.Status
			}
		}
		return nil, e
	}
	return res, nil
}

func (c *Client) json(ctx context.Context, method, path string, body, out any) error {
	r, err := httpc.JSONBody(body)
	if err != nil {
		return err
	}
	var h http.Header
	if r != nil {
		h = http.Header{"Content-Type": {"application/json"}}
	}
	res, err := c.request(ctx, method, path, nil, r, h)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if out == nil {
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	return json.NewDecoder(res.Body).Decode(out)
}

/* -------------------------------------------------------------- buckets */

// Bucket is a bucket of files.
type Bucket struct {
	ID               string     `json:"id"`
	Name             string     `json:"name"`
	Owner            string     `json:"owner,omitempty"`
	Public           bool       `json:"public"`
	FileSizeLimit    *int64     `json:"file_size_limit"`
	AllowedMimeTypes []string   `json:"allowed_mime_types"`
	CreatedAt        *time.Time `json:"created_at,omitempty"`
	UpdatedAt        *time.Time `json:"updated_at,omitempty"`
}

// BucketOptions are the settings of a bucket.
type BucketOptions struct {
	// Public buckets' files can be read by anyone with their address.
	Public bool
	// FileSizeLimit in bytes; 0 is no limit of the bucket's own.
	FileSizeLimit int64
	// AllowedMimeTypes such as "image/*"; empty allows all.
	AllowedMimeTypes []string
}

func (o BucketOptions) wire(id string) map[string]any {
	m := map[string]any{"public": o.Public}
	if id != "" {
		m["id"], m["name"] = id, id
	}
	if o.FileSizeLimit > 0 {
		m["file_size_limit"] = o.FileSizeLimit
	} else {
		m["file_size_limit"] = nil
	}
	if o.AllowedMimeTypes != nil {
		m["allowed_mime_types"] = o.AllowedMimeTypes
	} else {
		m["allowed_mime_types"] = nil
	}
	return m
}

// ListBuckets returns the buckets the caller may see.
func (c *Client) ListBuckets(ctx context.Context) ([]Bucket, error) {
	var out []Bucket
	return out, c.json(ctx, http.MethodGet, "bucket", nil, &out)
}

// GetBucket returns a bucket.
func (c *Client) GetBucket(ctx context.Context, id string) (*Bucket, error) {
	var out Bucket
	if err := c.json(ctx, http.MethodGet, "bucket/"+url.PathEscape(id), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CreateBucket adds a bucket.
func (c *Client) CreateBucket(ctx context.Context, id string, opts BucketOptions) error {
	return c.json(ctx, http.MethodPost, "bucket", opts.wire(id), nil)
}

// UpdateBucket changes a bucket's settings.
func (c *Client) UpdateBucket(ctx context.Context, id string, opts BucketOptions) error {
	return c.json(ctx, http.MethodPut, "bucket/"+url.PathEscape(id), opts.wire(id), nil)
}

// EmptyBucket deletes every file in a bucket.
func (c *Client) EmptyBucket(ctx context.Context, id string) error {
	return c.json(ctx, http.MethodPost, "bucket/"+url.PathEscape(id)+"/empty", struct{}{}, nil)
}

// DeleteBucket removes an empty bucket.
func (c *Client) DeleteBucket(ctx context.Context, id string) error {
	return c.json(ctx, http.MethodDelete, "bucket/"+url.PathEscape(id), nil, nil)
}

/* ---------------------------------------------------------------- files */

// From works with the files of a bucket.
func (c *Client) From(bucket string) *BucketFiles { return &BucketFiles{c: c, bucket: bucket} }

// BucketFiles are the files of one bucket.
type BucketFiles struct {
	c      *Client
	bucket string
}

// objectPath escapes each part of a file's path.
func (b *BucketFiles) objectPath(word, name string) string {
	parts := strings.Split(strings.Trim(name, "/"), "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	p := url.PathEscape(b.bucket) + "/" + strings.Join(parts, "/")
	if word != "" {
		p = word + "/" + p
	}
	return "object/" + p
}

// FileOptions are the options of an upload.
type FileOptions struct {
	// ContentType of the file; "" lets the server guess, as
	// application/octet-stream.
	ContentType string
	// CacheControl max-age in seconds; 0 is the default, 3600.
	CacheControl int
	// Upsert replaces a file already at the path; without it that is an error.
	Upsert bool
	// Metadata is stored with the file and returned by Info.
	Metadata map[string]any
}

// UploadResult names the file written.
type UploadResult struct {
	ID       string `json:"Id"`
	Key      string `json:"Key"`
	Path     string `json:"-"`
	FullPath string `json:"-"`
}

func (o *FileOptions) header(upsert bool) (http.Header, error) {
	if o == nil {
		o = &FileOptions{}
	}
	h := http.Header{}
	ct := o.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	h.Set("Content-Type", ct)
	cc := o.CacheControl
	if cc == 0 {
		cc = 3600
	}
	h.Set("Cache-Control", "max-age="+strconv.Itoa(cc))
	if upsert || o.Upsert {
		h.Set("x-upsert", "true")
	}
	if o.Metadata != nil {
		raw, err := json.Marshal(o.Metadata)
		if err != nil {
			return nil, err
		}
		h.Set("x-metadata", base64.StdEncoding.EncodeToString(raw))
	}
	return h, nil
}

func (b *BucketFiles) send(ctx context.Context, method, path string, body io.Reader, opts *FileOptions, upsert bool) (*UploadResult, error) {
	h, err := opts.header(upsert)
	if err != nil {
		return nil, err
	}
	res, err := b.c.request(ctx, method, b.objectPath("", path), nil, body, h)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var out UploadResult
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return nil, err
	}
	out.Path = strings.Trim(path, "/")
	out.FullPath = out.Key
	return &out, nil
}

// Upload writes a file at path, read from body as it is sent.
func (b *BucketFiles) Upload(ctx context.Context, path string, body io.Reader, opts *FileOptions) (*UploadResult, error) {
	return b.send(ctx, http.MethodPost, path, body, opts, false)
}

// Update replaces the file at path.
func (b *BucketFiles) Update(ctx context.Context, path string, body io.Reader, opts *FileOptions) (*UploadResult, error) {
	return b.send(ctx, http.MethodPut, path, body, opts, true)
}

// DownloadOptions are the options of Download.
type DownloadOptions struct {
	// Range such as "bytes=0-1023" reads part of the file.
	Range string
}

// Download opens a file for reading. The caller closes it.
func (b *BucketFiles) Download(ctx context.Context, path string, opts *DownloadOptions) (io.ReadCloser, error) {
	h := http.Header{}
	if opts != nil && opts.Range != "" {
		h.Set("Range", opts.Range)
	}
	res, err := b.c.request(ctx, http.MethodGet, b.objectPath("authenticated", path), nil, nil, h)
	if err != nil {
		return nil, err
	}
	return res.Body, nil
}

// DownloadBytes reads a whole file.
func (b *BucketFiles) DownloadBytes(ctx context.Context, path string) ([]byte, error) {
	r, err := b.Download(ctx, path, nil)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

// FileInfo is what Info says of a file.
type FileInfo struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Version      string          `json:"version"`
	BucketID     string          `json:"bucket_id"`
	Size         int64           `json:"size"`
	ContentType  string          `json:"content_type"`
	CacheControl string          `json:"cache_control"`
	ETag         string          `json:"etag"`
	LastModified string          `json:"last_modified"`
	CreatedAt    string          `json:"created_at"`
	Metadata     json.RawMessage `json:"metadata,omitempty"`
}

// Info returns what is known of a file.
func (b *BucketFiles) Info(ctx context.Context, path string) (*FileInfo, error) {
	var out FileInfo
	if err := b.c.json(ctx, http.MethodGet, b.objectPath("info", path), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Exists says whether there is a file at path the caller may read.
func (b *BucketFiles) Exists(ctx context.Context, path string) (bool, error) {
	res, err := b.c.request(ctx, http.MethodHead, b.objectPath("authenticated", path), nil, nil, nil)
	if err != nil {
		if e, ok := err.(*Error); ok && (e.Status == http.StatusNotFound || e.Status == http.StatusBadRequest) {
			return false, nil
		}
		return false, err
	}
	res.Body.Close()
	return true, nil
}

// ListOptions are the options of List.
type ListOptions struct {
	// Limit 0 is the server's default, 100.
	Limit  int
	Offset int
	// Search keeps the names that contain this text.
	Search string
	// SortBy is "name" (the default), "created_at", "updated_at" or
	// "last_accessed_at"; Descending reverses it.
	SortBy     string
	Descending bool
}

// FileObject is a file or folder in a listing. Folders have no ID.
type FileObject struct {
	Name           string          `json:"name"`
	ID             *string         `json:"id"`
	UpdatedAt      *time.Time      `json:"updated_at"`
	CreatedAt      *time.Time      `json:"created_at"`
	LastAccessedAt *time.Time      `json:"last_accessed_at"`
	Metadata       json.RawMessage `json:"metadata"`
}

// List returns the files and folders in a folder ("" is the bucket's top).
func (b *BucketFiles) List(ctx context.Context, folder string, opts *ListOptions) ([]FileObject, error) {
	if opts == nil {
		opts = &ListOptions{}
	}
	body := map[string]any{"prefix": strings.Trim(folder, "/"), "offset": opts.Offset, "search": opts.Search}
	limit := opts.Limit
	if limit == 0 {
		limit = 100
	}
	body["limit"] = limit
	col, order := opts.SortBy, "asc"
	if col == "" {
		col = "name"
	}
	if opts.Descending {
		order = "desc"
	}
	body["sortBy"] = map[string]string{"column": col, "order": order}
	var out []FileObject
	return out, b.c.json(ctx, http.MethodPost, "object/list/"+url.PathEscape(b.bucket), body, &out)
}

// Remove deletes files; it returns the ones that were there.
func (b *BucketFiles) Remove(ctx context.Context, paths ...string) ([]FileObject, error) {
	var out []FileObject
	return out, b.c.json(ctx, http.MethodDelete, "object/"+url.PathEscape(b.bucket), map[string]any{"prefixes": paths}, &out)
}

// MoveOptions are the options of Move and Copy.
type MoveOptions struct {
	// DestinationBucket, when another bucket.
	DestinationBucket string
}

// Move renames a file, or moves it to another bucket.
func (b *BucketFiles) Move(ctx context.Context, from, to string, opts *MoveOptions) error {
	return b.c.json(ctx, http.MethodPost, "object/move", b.moveBody(from, to, opts), nil)
}

// Copy copies a file; it returns the new file's key.
func (b *BucketFiles) Copy(ctx context.Context, from, to string, opts *MoveOptions) (string, error) {
	var out UploadResult
	err := b.c.json(ctx, http.MethodPost, "object/copy", b.moveBody(from, to, opts), &out)
	return out.Key, err
}

func (b *BucketFiles) moveBody(from, to string, opts *MoveOptions) map[string]any {
	m := map[string]any{"bucketId": b.bucket, "sourceKey": from, "destinationKey": to}
	if opts != nil && opts.DestinationBucket != "" {
		m["destinationBucket"] = opts.DestinationBucket
	}
	return m
}

/* ---------------------------------------------------------- addresses */

// root is the project's Storage address the server's paths are relative to.
func (b *BucketFiles) root() string { return strings.TrimRight(b.c.cfg.BaseURL, "/") }

// SignedURLOptions are the options of CreateSignedURL.
type SignedURLOptions struct {
	// Download makes the browser save the file; DownloadAs names it.
	Download   bool
	DownloadAs string
}

func (o *SignedURLOptions) apply(u string) string {
	if o == nil || (!o.Download && o.DownloadAs == "") {
		return u
	}
	sep := "?"
	if strings.Contains(u, "?") {
		sep = "&"
	}
	return u + sep + "download=" + url.QueryEscape(o.DownloadAs)
}

// CreateSignedURL returns an address anyone can read the file at for
// expiresIn.
func (b *BucketFiles) CreateSignedURL(ctx context.Context, path string, expiresIn time.Duration, opts *SignedURLOptions) (string, error) {
	var out struct {
		SignedURL string `json:"signedURL"`
	}
	body := map[string]any{"expiresIn": int(expiresIn / time.Second)}
	if err := b.c.json(ctx, http.MethodPost, b.objectPath("sign", path), body, &out); err != nil {
		return "", err
	}
	return opts.apply(b.root() + out.SignedURL), nil
}

// SignedURL is one address of CreateSignedURLs.
type SignedURL struct {
	Path      string
	SignedURL string
	Error     string
}

// CreateSignedURLs signs many files at once.
func (b *BucketFiles) CreateSignedURLs(ctx context.Context, paths []string, expiresIn time.Duration, opts *SignedURLOptions) ([]SignedURL, error) {
	var raw []struct {
		Error     *string `json:"error"`
		Path      string  `json:"path"`
		SignedURL *string `json:"signedURL"`
	}
	body := map[string]any{"expiresIn": int(expiresIn / time.Second), "paths": paths}
	if err := b.c.json(ctx, http.MethodPost, "object/sign/"+url.PathEscape(b.bucket), body, &raw); err != nil {
		return nil, err
	}
	out := make([]SignedURL, len(raw))
	for i, r := range raw {
		out[i].Path = r.Path
		if r.SignedURL != nil {
			out[i].SignedURL = opts.apply(b.root() + *r.SignedURL)
		}
		if r.Error != nil {
			out[i].Error = *r.Error
		}
	}
	return out, nil
}

// SignedUpload is an address a file may be uploaded to once, by anyone
// who has it, without an API key.
type SignedUpload struct {
	SignedURL string
	Path      string
	Token     string
}

// CreateSignedUploadURL makes an upload address for path, good for two
// hours. upsert lets the upload replace a file already there.
func (b *BucketFiles) CreateSignedUploadURL(ctx context.Context, path string, upsert bool) (*SignedUpload, error) {
	h := http.Header{}
	if upsert {
		h.Set("x-upsert", "true")
	}
	res, err := b.c.request(ctx, http.MethodPost, b.objectPath("upload/sign", path), nil, nil, h)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var out struct {
		URL   string `json:"url"`
		Token string `json:"token"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &SignedUpload{SignedURL: b.root() + out.URL, Path: strings.Trim(path, "/"), Token: out.Token}, nil
}

// UploadToSignedURL uploads a file with a token from CreateSignedUploadURL.
func (b *BucketFiles) UploadToSignedURL(ctx context.Context, path, token string, body io.Reader, opts *FileOptions) (*UploadResult, error) {
	h, err := opts.header(false)
	if err != nil {
		return nil, err
	}
	res, err := b.c.request(ctx, http.MethodPut, b.objectPath("upload/sign", path), url.Values{"token": {token}}, body, h)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	var out UploadResult
	if len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, &out); err != nil {
			return nil, fmt.Errorf("storage: decoding the answer: %w", err)
		}
	}
	out.Path = strings.Trim(path, "/")
	out.FullPath = out.Key
	return &out, nil
}

// PublicURL is the address of a file in a public bucket. It is worked out
// here, without asking the server, and works only when the bucket is public.
func (b *BucketFiles) PublicURL(path string, opts *SignedURLOptions) string {
	return opts.apply(b.root() + "/" + b.objectPath("public", path))
}
