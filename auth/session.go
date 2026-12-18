package auth

import (
	"context"
	"sync"
	"time"
)

// refreshBefore: an access token this close to expiring is renewed first.
const refreshBefore = 60 * time.Second

// SessionSource hands out a session's access token and renews the session
// with its refresh token when the token is about to expire. It is safe to
// share between goroutines; renewing happens on demand, inside Token, so no
// goroutine runs in the background.
type SessionSource struct {
	c        *Client
	mu       sync.Mutex
	s        *Session
	onChange func(*Session)
	now      func() time.Time
}

// NewSessionSource keeps s renewed. onChange, when not nil, is called with
// every renewed session, so the program can store it.
func (c *Client) NewSessionSource(s *Session, onChange func(*Session)) *SessionSource {
	return &SessionSource{c: c, s: s, onChange: onChange, now: time.Now}
}

// Session returns the current session.
func (ss *SessionSource) Session() *Session {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.s
}

// Token returns a valid access token, renewing the session if needed.
func (ss *SessionSource) Token(ctx context.Context) (string, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.s == nil {
		return "", nil
	}
	if ss.s.ExpiresAt == 0 || ss.s.RefreshToken == "" || ss.now().Add(refreshBefore).Before(ss.s.Expiry()) {
		return ss.s.AccessToken, nil
	}
	next, err := ss.c.RefreshSession(ctx, ss.s.RefreshToken)
	if err != nil {
		return "", err
	}
	if next.User == nil {
		next.User = ss.s.User
	}
	ss.s = next
	if ss.onChange != nil {
		ss.onChange(next)
	}
	return next.AccessToken, nil
}

// Refresh renews the session now.
func (ss *SessionSource) Refresh(ctx context.Context) (*Session, error) {
	ss.mu.Lock()
	cur := ss.s
	ss.mu.Unlock()
	if cur == nil {
		return nil, &Error{Code: "session_missing", Message: "no session to refresh"}
	}
	next, err := ss.c.RefreshSession(ctx, cur.RefreshToken)
	if err != nil {
		return nil, err
	}
	ss.mu.Lock()
	ss.s = next
	ss.mu.Unlock()
	if ss.onChange != nil {
		ss.onChange(next)
	}
	return next, nil
}
