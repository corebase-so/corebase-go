// Package postgrest queries a Corebase project's database through its REST
// API (/rest/v1): select, insert, upsert, update, delete and calling
// functions, with row level security applied as the caller.
//
//	var todos []Todo
//	_, err := client.From("todos").
//		Select("id, title, done").
//		Eq("done", false).
//		Order("id", nil).
//		Limit(20).
//		ExecuteTo(ctx, &todos)
//
// Every method of a builder returns a new builder, so a builder may be kept
// and built on more than once.
package postgrest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/corebase-so/corebase-go/internal/httpc"
)

// Client is the REST API of one schema of a project.
type Client struct {
	cfg    *httpc.Config
	schema string
}

// New returns a client of the REST API at cfg.BaseURL (…/rest/v1). schema
// "" is the project's default schema, public.
func New(cfg *httpc.Config, schema string) *Client {
	return &Client{cfg: cfg, schema: schema}
}

// Schema returns a client of another schema. The schema must be one the
// project exposes.
func (c *Client) Schema(name string) *Client {
	return &Client{cfg: c.cfg, schema: name}
}

// From starts a query on a table or view.
func (c *Client) From(table string) *QueryBuilder {
	return &QueryBuilder{c: c, path: url.PathEscape(table)}
}

// RPC calls a database function with POST. args is encoded as JSON (a
// struct or a map of the function's arguments), or nil for none. Corebase
// does not filter, order or pick columns of a function's result yet: do
// that in the function.
func (c *Client) RPC(fn string, args any) *Builder {
	b := c.newBuilder("rpc/"+url.PathEscape(fn), http.MethodPost)
	b.body = args
	if args == nil {
		b.body = struct{}{}
	}
	return b
}

// QueryBuilder starts an operation on a table.
type QueryBuilder struct {
	c    *Client
	path string
}

// SelectOptions are the options of Select.
type SelectOptions struct {
	// Head asks for the count only, no rows.
	Head bool
	// Count is "exact", "planned" or "estimated".
	Count string
}

// Select reads rows. columns is PostgREST's select list: "*", "id, title",
// "*, author:authors(name)"; "" is "*".
func (q *QueryBuilder) Select(columns string, opts ...SelectOptions) *Builder {
	b := q.c.newBuilder(q.path, http.MethodGet)
	b.query.Set("select", cleanColumns(columns))
	for _, o := range opts {
		if o.Head {
			b.method = http.MethodHead
		}
		if o.Count != "" {
			b.prefer("count", o.Count)
		}
	}
	return b
}

// InsertOptions are the options of Insert.
type InsertOptions struct {
	// Count is "exact", "planned" or "estimated".
	Count string
	// DefaultToNull: when inserting many rows, a column a row leaves out is
	// null (true) or the column's default (false, the default).
	DefaultToNull bool
}

// Insert adds a row (a struct or a map) or rows (a slice). The rows written
// come back only when Select is called on the result.
func (q *QueryBuilder) Insert(values any, opts ...InsertOptions) *Builder {
	var o InsertOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	b := q.c.newBuilder(q.path, http.MethodPost)
	b.body = values
	b.mutation = true
	if o.Count != "" {
		b.prefer("count", o.Count)
	}
	b.err = b.setColumns(values, o.DefaultToNull)
	return b
}

// UpsertOptions are the options of Upsert.
type UpsertOptions struct {
	// OnConflict names the unique columns rows are matched on, comma
	// separated; "" is the primary key.
	OnConflict string
	// IgnoreDuplicates leaves rows that are already there as they are.
	IgnoreDuplicates bool
	// Count is "exact", "planned" or "estimated".
	Count string
	// DefaultToNull: see InsertOptions.
	DefaultToNull bool
}

// Upsert inserts rows, or updates those already there.
func (q *QueryBuilder) Upsert(values any, opts ...UpsertOptions) *Builder {
	var o UpsertOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	b := q.c.newBuilder(q.path, http.MethodPost)
	b.body = values
	b.mutation = true
	if o.IgnoreDuplicates {
		b.prefer("resolution", "ignore-duplicates")
	} else {
		b.prefer("resolution", "merge-duplicates")
	}
	if o.OnConflict != "" {
		b.query.Set("on_conflict", o.OnConflict)
	}
	if o.Count != "" {
		b.prefer("count", o.Count)
	}
	b.err = b.setColumns(values, o.DefaultToNull)
	return b
}

// Update changes the rows the filters match. Without a filter it changes
// every row the caller may change.
func (q *QueryBuilder) Update(values any, count ...string) *Builder {
	b := q.c.newBuilder(q.path, http.MethodPatch)
	b.body = values
	b.mutation = true
	if len(count) > 0 && count[0] != "" {
		b.prefer("count", count[0])
	}
	return b
}

// Delete removes the rows the filters match.
func (q *QueryBuilder) Delete(count ...string) *Builder {
	b := q.c.newBuilder(q.path, http.MethodDelete)
	b.mutation = true
	if len(count) > 0 && count[0] != "" {
		b.prefer("count", count[0])
	}
	return b
}

// cleanColumns removes white space outside of quotes, as PostgREST wants.
func cleanColumns(columns string) string {
	if strings.TrimSpace(columns) == "" {
		return "*"
	}
	var sb strings.Builder
	quoted := false
	for _, r := range columns {
		switch {
		case r == '"':
			quoted = !quoted
			sb.WriteRune(r)
		case !quoted && (r == ' ' || r == '\t' || r == '\n' || r == '\r'):
		default:
			sb.WriteRune(r)
		}
	}
	return sb.String()
}

// Builder is a request being built: filters, order, limits, then Execute.
type Builder struct {
	c        *Client
	path     string
	method   string
	query    url.Values
	header   http.Header
	prefs    []string
	body     any
	mutation bool
	single   bool
	maybe    bool
	err      error
}

func (c *Client) newBuilder(path, method string) *Builder {
	return &Builder{c: c, path: path, method: method, query: url.Values{}, header: http.Header{}}
}

func (b *Builder) clone() *Builder {
	cp := *b
	cp.query = url.Values{}
	for k, v := range b.query {
		cp.query[k] = append([]string(nil), v...)
	}
	cp.header = b.header.Clone()
	cp.prefs = append([]string(nil), b.prefs...)
	return &cp
}

func (b *Builder) prefer(key, value string) {
	for i, p := range b.prefs {
		if strings.HasPrefix(p, key+"=") {
			b.prefs[i] = key + "=" + value
			return
		}
	}
	b.prefs = append(b.prefs, key+"="+value)
}

// setColumns names the columns of a bulk insert, so a row that leaves one
// out gets the column's default rather than null.
func (b *Builder) setColumns(values any, defaultToNull bool) error {
	raw, err := json.Marshal(values)
	if err != nil {
		return err
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '[' {
		return nil
	}
	var rows []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil // not rows of objects: let the server say what is wrong
	}
	seen := map[string]bool{}
	var cols []string
	for _, r := range rows {
		for k := range r {
			if !seen[k] {
				seen[k] = true
				cols = append(cols, k)
			}
		}
	}
	if len(cols) > 0 {
		quoted := make([]string, len(cols))
		for i, c := range cols {
			quoted[i] = `"` + c + `"`
		}
		b.query.Set("columns", strings.Join(quoted, ","))
	}
	if !defaultToNull {
		b.prefer("missing", "default")
	}
	return nil
}

/* ------------------------------------------------------------- filters */

// Filter adds a filter in PostgREST's own words: Filter("age", "gte", 18),
// Filter("tags", "cs", "{a,b}"). value is written as is.
func (b *Builder) Filter(column, operator string, value any) *Builder {
	cp := b.clone()
	cp.query.Add(column, operator+"."+formatValue(value))
	return cp
}

// Eq: column = value.
func (b *Builder) Eq(column string, value any) *Builder { return b.Filter(column, "eq", value) }

// Neq: column <> value.
func (b *Builder) Neq(column string, value any) *Builder { return b.Filter(column, "neq", value) }

// Gt: column > value.
func (b *Builder) Gt(column string, value any) *Builder { return b.Filter(column, "gt", value) }

// Gte: column >= value.
func (b *Builder) Gte(column string, value any) *Builder { return b.Filter(column, "gte", value) }

// Lt: column < value.
func (b *Builder) Lt(column string, value any) *Builder { return b.Filter(column, "lt", value) }

// Lte: column <= value.
func (b *Builder) Lte(column string, value any) *Builder { return b.Filter(column, "lte", value) }

// Like: column LIKE pattern (case sensitive, % matches anything).
func (b *Builder) Like(column, pattern string) *Builder { return b.Filter(column, "like", pattern) }

// ILike: column ILIKE pattern (case insensitive).
func (b *Builder) ILike(column, pattern string) *Builder { return b.Filter(column, "ilike", pattern) }

// Is: column IS value, where value is nil, true or false.
func (b *Builder) Is(column string, value any) *Builder { return b.Filter(column, "is", value) }

// In: column is one of values.
func (b *Builder) In(column string, values any) *Builder {
	return b.Filter(column, "in", "("+strings.Join(listValues(values, true), ",")+")")
}

// Contains: column (an array, range or jsonb) contains value. value is a
// slice for an array, a map or struct for jsonb, or a string written as is.
func (b *Builder) Contains(column string, value any) *Builder {
	return b.Filter(column, "cs", containerValue(value))
}

// ContainedBy: column is contained in value.
func (b *Builder) ContainedBy(column string, value any) *Builder {
	return b.Filter(column, "cd", containerValue(value))
}

// Overlaps: column (an array or range) and value have something in common.
func (b *Builder) Overlaps(column string, value any) *Builder {
	return b.Filter(column, "ov", containerValue(value))
}

// TextSearchOptions are the options of TextSearch.
type TextSearchOptions struct {
	// Config is the text search configuration, such as "english".
	Config string
	// Type is "plain", "phrase", "websearch" or "" for to_tsquery.
	Type string
}

// TextSearch: column (a tsvector) matches query.
func (b *Builder) TextSearch(column, query string, opts *TextSearchOptions) *Builder {
	op := "fts"
	if opts != nil {
		switch opts.Type {
		case "plain":
			op = "plfts"
		case "phrase":
			op = "phfts"
		case "websearch":
			op = "wfts"
		}
		if opts.Config != "" {
			op += "(" + opts.Config + ")"
		}
	}
	return b.Filter(column, op, query)
}

// Match: every column equals its value.
func (b *Builder) Match(values map[string]any) *Builder {
	cp := b
	for k, v := range values {
		cp = cp.Eq(k, v)
	}
	if cp == b {
		cp = b.clone()
	}
	return cp
}

// Not negates a filter: Not("status", "eq", "done").
func (b *Builder) Not(column, operator string, value any) *Builder {
	return b.Filter(column, "not."+operator, value)
}

// Or matches rows any of filters match, in PostgREST's words:
// Or("id.eq.1,title.ilike.*draft*"). referencedTable applies it to an
// embedded table.
func (b *Builder) Or(filters string, referencedTable ...string) *Builder {
	key := "or"
	if len(referencedTable) > 0 && referencedTable[0] != "" {
		key = referencedTable[0] + ".or"
	}
	cp := b.clone()
	cp.query.Add(key, "("+filters+")")
	return cp
}

/* ----------------------------------------------------------- modifiers */

// OrderOptions are the options of Order.
type OrderOptions struct {
	// Descending sorts from the largest value.
	Descending bool
	// NullsFirst puts nulls first; by default they come last when ascending.
	NullsFirst bool
	// ReferencedTable orders the rows of an embedded table.
	ReferencedTable string
}

// Order sorts by column. Called again, it sorts by the next column too.
func (b *Builder) Order(column string, opts *OrderOptions) *Builder {
	if opts == nil {
		opts = &OrderOptions{}
	}
	key := "order"
	if opts.ReferencedTable != "" {
		key = opts.ReferencedTable + ".order"
	}
	dir := "asc"
	if opts.Descending {
		dir = "desc"
	}
	nulls := "nullslast"
	if opts.NullsFirst {
		nulls = "nullsfirst"
	}
	cp := b.clone()
	term := column + "." + dir + "." + nulls
	if prev := cp.query.Get(key); prev != "" {
		term = prev + "," + term
	}
	cp.query.Set(key, term)
	return cp
}

// Limit returns at most n rows. referencedTable limits an embedded table.
func (b *Builder) Limit(n int, referencedTable ...string) *Builder {
	cp := b.clone()
	cp.query.Set(prefixed("limit", referencedTable), strconv.Itoa(n))
	return cp
}

// Range returns rows from to to, counted from 0, both included.
func (b *Builder) Range(from, to int, referencedTable ...string) *Builder {
	cp := b.clone()
	cp.query.Set(prefixed("offset", referencedTable), strconv.Itoa(from))
	cp.query.Set(prefixed("limit", referencedTable), strconv.Itoa(to-from+1))
	return cp
}

func prefixed(key string, table []string) string {
	if len(table) > 0 && table[0] != "" {
		return table[0] + "." + key
	}
	return key
}

// Select, after Insert, Upsert, Update or Delete, returns the rows written
// with these columns.
func (b *Builder) Select(columns string) *Builder {
	cp := b.clone()
	cp.query.Set("select", cleanColumns(columns))
	if cp.mutation {
		cp.prefer("return", "representation")
	}
	return cp
}

// Single asks for exactly one row: Data is that row, not a list, and it is
// an error when there are none or more.
func (b *Builder) Single() *Builder {
	cp := b.clone()
	cp.single = true
	cp.header.Set("Accept", "application/vnd.pgrst.object+json")
	return cp
}

// MaybeSingle asks for one row or none: Data is the row, or null.
func (b *Builder) MaybeSingle() *Builder {
	cp := b.clone()
	cp.maybe = true
	return cp
}

// Header sets a request header.
func (b *Builder) Header(key, value string) *Builder {
	cp := b.clone()
	cp.header.Set(key, value)
	return cp
}

/* ------------------------------------------------------------- execute */

// Response is what a request returned.
type Response struct {
	// Data is the JSON the server answered: rows, a row (Single), or what
	// the function returned. Empty when nothing was asked back.
	Data json.RawMessage
	// Count is the number of rows matched, when a count was asked for.
	Count *int64
	// Status is the HTTP status.
	Status int
}

// Error is an error answered by the REST API.
type Error struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Details string `json:"details"`
	Hint    string `json:"hint"`
}

func (e *Error) Error() string {
	s := e.Message
	if e.Code != "" {
		s = e.Code + ": " + s
	}
	if e.Details != "" {
		s += " (" + e.Details + ")"
	}
	return s
}

// Execute sends the request.
func (b *Builder) Execute(ctx context.Context) (*Response, error) {
	if b.err != nil {
		return nil, b.err
	}
	var body io.Reader
	if b.body != nil && b.method != http.MethodGet && b.method != http.MethodHead {
		r, err := httpc.JSONBody(b.body)
		if err != nil {
			return nil, err
		}
		body = r
	}
	req, err := b.c.cfg.NewRequest(ctx, b.method, b.c.cfg.URL(b.path, b.query), body, "")
	if err != nil {
		return nil, err
	}
	for k, vs := range b.header {
		req.Header[k] = vs
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if b.c.schema != "" {
		if b.method == http.MethodGet || b.method == http.MethodHead {
			req.Header.Set("Accept-Profile", b.c.schema)
		} else {
			req.Header.Set("Content-Profile", b.c.schema)
		}
	}
	if len(b.prefs) > 0 {
		req.Header.Set("Prefer", strings.Join(b.prefs, ","))
	}
	res, err := b.c.cfg.Client().Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		e := &Error{Status: res.StatusCode}
		if json.Unmarshal(data, e) != nil || e.Message == "" {
			e.Message = strings.TrimSpace(string(data))
			if e.Message == "" {
				e.Message = res.Status
			}
		}
		return nil, e
	}
	out := &Response{Data: data, Status: res.StatusCode, Count: parseCount(res.Header.Get("Content-Range"))}
	if b.maybe && len(bytes.TrimSpace(data)) > 0 {
		var rows []json.RawMessage
		if err := json.Unmarshal(data, &rows); err == nil {
			switch len(rows) {
			case 0:
				out.Data = json.RawMessage("null")
			case 1:
				out.Data = rows[0]
			default:
				return nil, &Error{Status: http.StatusNotAcceptable, Code: "PGRST116",
					Message: "JSON object requested, multiple (or no) rows returned",
					Details: fmt.Sprintf("Results contain %d rows, application/vnd.pgrst.object+json requires 1 row", len(rows))}
			}
		}
	}
	return out, nil
}

// ExecuteTo sends the request and decodes Data into dst, a pointer to a
// slice of rows, or to one row after Single or MaybeSingle.
func (b *Builder) ExecuteTo(ctx context.Context, dst any) (*Response, error) {
	res, err := b.Execute(ctx)
	if err != nil {
		return nil, err
	}
	if dst != nil && len(bytes.TrimSpace(res.Data)) > 0 {
		if err := json.Unmarshal(res.Data, dst); err != nil {
			return res, fmt.Errorf("postgrest: decoding the answer: %w", err)
		}
	}
	return res, nil
}

func parseCount(contentRange string) *int64 {
	_, total, ok := strings.Cut(contentRange, "/")
	if !ok || total == "*" {
		return nil
	}
	n, err := strconv.ParseInt(total, 10, 64)
	if err != nil {
		return nil
	}
	return &n
}
