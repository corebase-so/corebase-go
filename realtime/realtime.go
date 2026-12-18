// Package realtime streams changes to a project's tables as they happen
// (/realtime/v1): inserts, updates and deletes, filtered by the caller's
// row level security.
//
//	ch := client.Realtime().Channel("todos")
//	ch.OnPostgresChanges(realtime.Changes{Event: "INSERT", Table: "todos"},
//		func(c realtime.Change) { fmt.Println(string(c.New)) })
//	if err := ch.Subscribe(ctx); err != nil { ... }
//	defer ch.Unsubscribe(context.Background())
//
// A table's changes are sent only once Realtime is switched on for it (in
// the console: the table in the Table editor, or Database → Publications).
// The connection is opened by the first Subscribe and opened again, with
// every channel joined again, when it breaks.
package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	heartbeatEvery = 25 * time.Second
	replyTimeout   = 10 * time.Second
	maxBackoff     = 10 * time.Second
)

// Options configure a Client.
type Options struct {
	// URL is the project's address, https://<ref>.corebase.so.
	URL string
	// Key is the project's API key.
	Key string
	// Token returns the caller's access token, or "" to act with the key.
	Token func(ctx context.Context) (string, error)
	// HTTPClient dials the WebSocket; nil is http.DefaultClient.
	HTTPClient *http.Client
	// Header is sent when dialing.
	Header http.Header
	// OnError is told of a broken connection or a refused join while the
	// client keeps trying. It may be nil.
	OnError func(error)
}

// Client is one WebSocket connection to a project's Realtime, shared by
// its channels.
type Client struct {
	opts Options

	mu       sync.Mutex
	conn     *websocket.Conn
	channels map[string]*Channel // by topic
	pending  map[string]chan reply
	token    string // the access token the channels last got
	cancel   context.CancelFunc
	closed   bool
	started  bool
	ready    chan struct{} // closed when a connection is up

	ref atomic.Int64
}

// New returns a client; it connects when a channel subscribes.
func New(opts Options) *Client {
	return &Client{opts: opts, channels: map[string]*Channel{}, pending: map[string]chan reply{}}
}

func (c *Client) endpoint() (string, error) {
	u, err := url.Parse(strings.TrimRight(c.opts.URL, "/") + "/realtime/v1/websocket")
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	u.RawQuery = url.Values{"apikey": {c.opts.Key}, "vsn": {"1.0.0"}}.Encode()
	return u.String(), nil
}

func (c *Client) nextRef() string { return strconv.FormatInt(c.ref.Add(1), 10) }

func (c *Client) accessToken(ctx context.Context) (string, error) {
	if c.opts.Token == nil {
		return "", nil
	}
	return c.opts.Token(ctx)
}

func (c *Client) report(err error) {
	if c.opts.OnError != nil && err != nil {
		c.opts.OnError(err)
	}
}

// connect opens the connection if it is not open, and keeps it open until
// Close.
func (c *Client) connect(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("realtime: the client is closed")
	}
	if c.conn != nil {
		c.mu.Unlock()
		return nil
	}
	if !c.started {
		// First connect: start the loop that keeps a connection open.
		c.started = true
		c.ready = make(chan struct{})
		loopCtx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		go c.run(loopCtx)
	}
	ready := c.ready
	c.mu.Unlock()
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run dials, reads until the connection breaks, and dials again.
func (c *Client) run(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		endpoint, err := c.endpoint()
		if err != nil {
			c.report(err)
			return
		}
		dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		conn, _, err := websocket.Dial(dialCtx, endpoint, &websocket.DialOptions{HTTPClient: c.opts.HTTPClient, HTTPHeader: c.opts.Header})
		cancel()
		if err != nil {
			c.report(fmt.Errorf("realtime: connecting: %w", err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = time.Second
		conn.SetReadLimit(16 << 20)

		c.mu.Lock()
		c.conn = conn
		ready := c.ready
		rejoin := make([]*Channel, 0, len(c.channels))
		for _, ch := range c.channels {
			rejoin = append(rejoin, ch)
		}
		c.mu.Unlock()
		select {
		case <-ready:
		default:
			close(ready)
		}

		connCtx, stop := context.WithCancel(ctx)
		go c.heartbeat(connCtx, conn)
		for _, ch := range rejoin {
			go func(ch *Channel) {
				jctx, cancel := context.WithTimeout(connCtx, replyTimeout)
				defer cancel()
				if err := ch.join(jctx); err != nil {
					c.report(fmt.Errorf("realtime: joining %s again: %w", ch.topic, err))
				}
			}(ch)
		}
		err = c.readLoop(connCtx, conn)
		stop()
		conn.Close(websocket.StatusNormalClosure, "")

		c.mu.Lock()
		c.conn = nil
		c.ready = make(chan struct{})
		for ref, p := range c.pending {
			close(p)
			delete(c.pending, ref)
		}
		c.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		c.report(fmt.Errorf("realtime: connection lost: %w", err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

type message struct {
	JoinRef *string         `json:"join_ref"`
	Ref     *string         `json:"ref"`
	Topic   string          `json:"topic"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

type reply struct {
	Status   string          `json:"status"`
	Response json.RawMessage `json:"response"`
}

func (c *Client) readLoop(ctx context.Context, conn *websocket.Conn) error {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var m message
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		if m.Event == "phx_reply" && m.Ref != nil {
			c.mu.Lock()
			p := c.pending[*m.Ref]
			delete(c.pending, *m.Ref)
			c.mu.Unlock()
			if p != nil {
				var r reply
				json.Unmarshal(m.Payload, &r)
				p <- r
				close(p)
			}
			continue
		}
		c.mu.Lock()
		ch := c.channels[m.Topic]
		c.mu.Unlock()
		if ch != nil {
			ch.deliver(m)
		}
	}
}

// send writes a frame; with a ref it waits for the reply.
func (c *Client) send(ctx context.Context, m message, wait bool) (*reply, error) {
	c.mu.Lock()
	conn := c.conn
	var p chan reply
	if wait {
		ref := c.nextRef()
		m.Ref = &ref
		p = make(chan reply, 1)
		c.pending[ref] = p
	}
	c.mu.Unlock()
	if conn == nil {
		return nil, errors.New("realtime: not connected")
	}
	if m.Payload == nil {
		m.Payload = json.RawMessage("{}")
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
		return nil, err
	}
	if !wait {
		return nil, nil
	}
	select {
	case r, ok := <-p:
		if !ok {
			return nil, errors.New("realtime: the connection closed before the reply")
		}
		return &r, nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, *m.Ref)
		c.mu.Unlock()
		return nil, ctx.Err()
	}
}

// heartbeat keeps the connection alive and hands a renewed access token to
// the channels.
func (c *Client) heartbeat(ctx context.Context, conn *websocket.Conn) {
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		hctx, cancel := context.WithTimeout(ctx, replyTimeout)
		_, err := c.send(hctx, message{Topic: "phoenix", Event: "heartbeat"}, true)
		cancel()
		if err != nil && ctx.Err() == nil {
			conn.Close(websocket.StatusGoingAway, "heartbeat timeout")
			return
		}
		c.pushToken(ctx)
	}
}

func (c *Client) pushToken(ctx context.Context) {
	tok, err := c.accessToken(ctx)
	if err != nil {
		c.report(fmt.Errorf("realtime: renewing the access token: %w", err))
		return
	}
	c.mu.Lock()
	if tok == "" || tok == c.token {
		c.mu.Unlock()
		return
	}
	c.token = tok
	var joined []*Channel
	for _, ch := range c.channels {
		joined = append(joined, ch)
	}
	c.mu.Unlock()
	payload, _ := json.Marshal(map[string]string{"access_token": tok})
	for _, ch := range joined {
		jr := ch.joinRefValue()
		c.send(ctx, message{JoinRef: &jr, Topic: ch.topic, Event: "access_token", Payload: payload}, false)
	}
}

// Close leaves every channel and closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	cancel := c.cancel
	c.channels = map[string]*Channel{}
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		return conn.Close(websocket.StatusNormalClosure, "")
	}
	return nil
}

/* -------------------------------------------------------------- channel */

// Channel is a named subscription on the connection.
type Channel struct {
	c        *Client
	topic    string
	mu       sync.Mutex
	bindings []binding
	joinRef  string
	onSystem func(status, message string)
}

// Changes says which changes to receive.
type Changes struct {
	// Event is "INSERT", "UPDATE", "DELETE" or "*" (the default).
	Event string
	// Schema defaults to "public".
	Schema string
	Table  string
	// Filter in PostgREST's words: "user_id=eq.42", "status=in.(a,b)".
	Filter string
}

// Change is one change to a row.
type Change struct {
	Schema string `json:"schema"`
	Table  string `json:"table"`
	// Type is INSERT, UPDATE or DELETE.
	Type            string `json:"type"`
	CommitTimestamp string `json:"commit_timestamp"`
	// New is the row after an insert or update.
	New json.RawMessage `json:"record"`
	// Old is the row before an update or delete; of a table with row level
	// security a delete carries only its primary key.
	Old     json.RawMessage `json:"old_record"`
	Columns []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"columns"`
	Errors json.RawMessage `json:"errors"`
}

type binding struct {
	want Changes
	id   int64 // the server's id, set by the join's reply
	fn   func(Change)
}

// Channel returns the channel of a name; calling it again with the same
// name returns the same channel.
func (c *Client) Channel(name string) *Channel {
	topic := "realtime:" + name
	c.mu.Lock()
	defer c.mu.Unlock()
	if ch := c.channels[topic]; ch != nil {
		return ch
	}
	return &Channel{c: c, topic: topic}
}

// OnPostgresChanges calls fn for every change that matches. Call it before
// Subscribe. fn runs on the connection's reading goroutine: a slow fn holds
// up the changes after it.
func (ch *Channel) OnPostgresChanges(want Changes, fn func(Change)) *Channel {
	if want.Event == "" {
		want.Event = "*"
	}
	if want.Schema == "" {
		want.Schema = "public"
	}
	ch.mu.Lock()
	ch.bindings = append(ch.bindings, binding{want: want, fn: fn})
	ch.mu.Unlock()
	return ch
}

// OnSystem calls fn with the server's notes on the channel, such as
// "Subscribed to PostgreSQL".
func (ch *Channel) OnSystem(fn func(status, message string)) *Channel {
	ch.mu.Lock()
	ch.onSystem = fn
	ch.mu.Unlock()
	return ch
}

func (ch *Channel) joinRefValue() string {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return ch.joinRef
}

// Subscribe connects if needed and joins the channel; it returns once the
// server has accepted it.
func (ch *Channel) Subscribe(ctx context.Context) error {
	if err := ch.c.connect(ctx); err != nil {
		return err
	}
	ch.c.mu.Lock()
	ch.c.channels[ch.topic] = ch
	ch.c.mu.Unlock()
	if err := ch.join(ctx); err != nil {
		ch.c.mu.Lock()
		if ch.c.channels[ch.topic] == ch {
			delete(ch.c.channels, ch.topic)
		}
		ch.c.mu.Unlock()
		return err
	}
	return nil
}

func (ch *Channel) join(ctx context.Context) error {
	tok, err := ch.c.accessToken(ctx)
	if err != nil {
		return err
	}
	ch.mu.Lock()
	changes := make([]map[string]string, len(ch.bindings))
	for i, b := range ch.bindings {
		m := map[string]string{"event": b.want.Event, "schema": b.want.Schema}
		if b.want.Table != "" {
			m["table"] = b.want.Table
		}
		if b.want.Filter != "" {
			m["filter"] = b.want.Filter
		}
		changes[i] = m
	}
	joinRef := ch.c.nextRef()
	ch.joinRef = joinRef
	ch.mu.Unlock()

	payload := map[string]any{
		"config": map[string]any{
			"broadcast":        map[string]any{"self": false, "ack": false},
			"presence":         map[string]any{"key": "", "enabled": false},
			"postgres_changes": changes,
			"private":          false,
		},
	}
	if tok != "" {
		payload["access_token"] = tok
	}
	raw, _ := json.Marshal(payload)
	r, err := ch.c.send(ctx, message{JoinRef: &joinRef, Topic: ch.topic, Event: "phx_join", Payload: raw}, true)
	if err != nil {
		return err
	}
	if r.Status != "ok" {
		var why struct {
			Reason string `json:"reason"`
		}
		json.Unmarshal(r.Response, &why)
		if why.Reason == "" {
			why.Reason = string(r.Response)
		}
		return fmt.Errorf("realtime: joining %s was refused: %s", ch.topic, why.Reason)
	}
	var ok struct {
		PostgresChanges []struct {
			ID int64 `json:"id"`
		} `json:"postgres_changes"`
	}
	json.Unmarshal(r.Response, &ok)
	ch.mu.Lock()
	for i := range ch.bindings {
		if i < len(ok.PostgresChanges) {
			ch.bindings[i].id = ok.PostgresChanges[i].ID
		}
	}
	ch.mu.Unlock()
	if tok != "" {
		ch.c.mu.Lock()
		ch.c.token = tok
		ch.c.mu.Unlock()
	}
	return nil
}

func (ch *Channel) deliver(m message) {
	switch m.Event {
	case "postgres_changes":
		var p struct {
			IDs  []int64 `json:"ids"`
			Data Change  `json:"data"`
		}
		if json.Unmarshal(m.Payload, &p) != nil {
			return
		}
		ch.mu.Lock()
		var fns []func(Change)
		for _, b := range ch.bindings {
			for _, id := range p.IDs {
				if id == b.id {
					fns = append(fns, b.fn)
					break
				}
			}
		}
		ch.mu.Unlock()
		for _, fn := range fns {
			fn(p.Data)
		}
	case "system":
		var p struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		}
		json.Unmarshal(m.Payload, &p)
		ch.mu.Lock()
		fn := ch.onSystem
		ch.mu.Unlock()
		if fn != nil {
			fn(p.Status, p.Message)
		}
	}
}

// Unsubscribe leaves the channel.
func (ch *Channel) Unsubscribe(ctx context.Context) error {
	ch.c.mu.Lock()
	joined := ch.c.channels[ch.topic] == ch
	delete(ch.c.channels, ch.topic)
	ch.c.mu.Unlock()
	if !joined {
		return nil
	}
	jr := ch.joinRefValue()
	_, err := ch.c.send(ctx, message{JoinRef: &jr, Topic: ch.topic, Event: "phx_leave"}, true)
	return err
}
