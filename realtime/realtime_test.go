package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeServer speaks enough of the protocol: it accepts joins, and closes
// the first connection right after the first join to make the client
// connect again. On later connections it sends a change after the join.
func fakeServer(t *testing.T, joins chan<- map[string]any) *httptest.Server {
	var conns atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("apikey") != "key" || r.URL.Query().Get("vsn") != "1.0.0" {
			http.Error(w, "bad key", 401)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		n := conns.Add(1)
		ctx := r.Context()
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var m message
			json.Unmarshal(data, &m)
			if m.Event != "phx_join" {
				continue
			}
			var p map[string]any
			json.Unmarshal(m.Payload, &p)
			joins <- p
			reply, _ := json.Marshal(message{JoinRef: m.JoinRef, Ref: m.Ref, Topic: m.Topic, Event: "phx_reply",
				Payload: json.RawMessage(`{"status":"ok","response":{"postgres_changes":[{"id":7}]}}`)})
			conn.Write(ctx, websocket.MessageText, reply)
			if n == 1 {
				conn.Close(websocket.StatusGoingAway, "restart")
				return
			}
			change, _ := json.Marshal(message{JoinRef: m.JoinRef, Topic: m.Topic, Event: "postgres_changes",
				Payload: json.RawMessage(`{"ids":[7],"data":{"type":"INSERT","table":"todos","record":{"id":1}}}`)})
			conn.Write(ctx, websocket.MessageText, change)
		}
	}))
}

func TestRejoinsAfterTheConnectionBreaks(t *testing.T) {
	joins := make(chan map[string]any, 4)
	srv := fakeServer(t, joins)
	defer srv.Close()

	c := New(Options{URL: srv.URL, Key: "key", Token: func(context.Context) (string, error) { return "user-jwt", nil }})
	defer c.Close()
	got := make(chan Change, 1)
	ch := c.Channel("room").OnPostgresChanges(Changes{Table: "todos", Filter: "id=eq.1"}, func(ch Change) { got <- ch })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := ch.Subscribe(ctx); err != nil {
		t.Fatal(err)
	}
	first := <-joins
	if first["access_token"] != "user-jwt" {
		t.Fatalf("join payload %v", first)
	}
	pc := first["config"].(map[string]any)["postgres_changes"].([]any)[0].(map[string]any)
	if pc["event"] != "*" || pc["schema"] != "public" || pc["table"] != "todos" || pc["filter"] != "id=eq.1" {
		t.Fatalf("postgres_changes %v", pc)
	}
	select {
	case <-joins: // joined again on the new connection
	case <-ctx.Done():
		t.Fatal("not joined again")
	}
	select {
	case change := <-got:
		if change.Type != "INSERT" || string(change.New) != `{"id":1}` {
			t.Fatalf("change %+v", change)
		}
	case <-ctx.Done():
		t.Fatal("no change delivered")
	}
}

func TestJoinRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var m message
			json.Unmarshal(data, &m)
			reply, _ := json.Marshal(message{Ref: m.Ref, Topic: m.Topic, Event: "phx_reply",
				Payload: json.RawMessage(`{"status":"error","response":{"reason":"the access token is invalid or has expired"}}`)})
			conn.Write(r.Context(), websocket.MessageText, reply)
		}
	}))
	defer srv.Close()
	c := New(Options{URL: srv.URL, Key: "key"})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := c.Channel("x").Subscribe(ctx)
	if err == nil || err.Error() != "realtime: joining realtime:x was refused: the access token is invalid or has expired" {
		t.Fatalf("err = %v", err)
	}
	c.mu.Lock()
	n := len(c.channels)
	c.mu.Unlock()
	if n != 0 {
		t.Fatalf("a refused channel is kept: %d", n)
	}
}
