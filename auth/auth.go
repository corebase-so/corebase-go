// Package auth signs a project's users up and in, reads and changes them,
// and manages them as an administrator (/auth/v1).
//
// A Go program usually acts in one of two ways:
//
//   - for a user: sign in, then act with the session's access token
//     (corebase.Client.WithSession), so row level security applies;
//   - as the server: with the service_role key, through Admin, and through
//     GetUser to find out who sent a request with an access token.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/corebase-so/corebase-go/internal/httpc"
)

// Client is the Auth API of a project.
type Client struct {
	cfg *httpc.Config
}

// New returns a client of the Auth API at cfg.BaseURL (…/auth/v1).
func New(cfg *httpc.Config) *Client { return &Client{cfg: cfg} }

// URL is the Auth API's address.
func (c *Client) URL() string { return strings.TrimRight(c.cfg.BaseURL, "/") }

// do sends a request to the Auth API and decodes the answer into out.
// bearer "" means the client's own token (or the API key).
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any, bearer string) (*http.Response, error) {
	r, err := httpc.JSONBody(body)
	if err != nil {
		return nil, err
	}
	req, err := c.cfg.NewRequest(ctx, method, c.cfg.URL(path, query), r, bearer)
	if err != nil {
		return nil, err
	}
	if r != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.cfg.Client().Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		e := &Error{}
		if json.Unmarshal(data, e) != nil || e.Message == "" {
			// GoTrue's other shapes: {"error": ..., "error_description": ...}
			var alt struct {
				Error       string `json:"error"`
				Description string `json:"error_description"`
				Message     string `json:"message"`
			}
			json.Unmarshal(data, &alt)
			e.Code = alt.Error
			e.Message = firstOf(alt.Description, alt.Message, strings.TrimSpace(string(data)), res.Status)
		}
		e.Status = res.StatusCode
		return res, e
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return res, err
		}
	}
	return res, nil
}

func firstOf(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}

// Settings returns the project's Auth settings: which providers are on,
// whether sign-ups are, and so on.
func (c *Client) Settings(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	_, err := c.do(ctx, http.MethodGet, "settings", nil, nil, &out, "")
	return out, err
}

/* -------------------------------------------------------------- sign up */

// SignUpParams are the details of a new user.
type SignUpParams struct {
	Email    string `json:"email,omitempty"`
	Phone    string `json:"phone,omitempty"`
	Password string `json:"password"`
	// Data is the user's metadata (user_metadata).
	Data map[string]any `json:"data,omitempty"`
	// RedirectTo is where the confirmation link leads.
	RedirectTo   string `json:"-"`
	CaptchaToken string `json:"-"`
}

// SignUp creates a user. When the project needs no confirmation the user is
// signed in at once and the response carries a session.
func (c *Client) SignUp(ctx context.Context, p SignUpParams) (*AuthResponse, error) {
	q := url.Values{}
	if p.RedirectTo != "" {
		q.Set("redirect_to", p.RedirectTo)
	}
	body := map[string]any{"email": p.Email, "phone": p.Phone, "password": p.Password}
	if p.Data != nil {
		body["data"] = p.Data
	}
	if p.CaptchaToken != "" {
		body["gotrue_meta_security"] = map[string]string{"captcha_token": p.CaptchaToken}
	}
	var raw json.RawMessage
	if _, err := c.do(ctx, http.MethodPost, "signup", q, body, &raw, ""); err != nil {
		return nil, err
	}
	return decodeAuthResponse(raw)
}

func decodeAuthResponse(raw json.RawMessage) (*AuthResponse, error) {
	var probe struct {
		AccessToken string `json:"access_token"`
	}
	json.Unmarshal(raw, &probe)
	if probe.AccessToken != "" {
		var s Session
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, err
		}
		return &AuthResponse{User: s.User, Session: &s}, nil
	}
	var u User
	if err := json.Unmarshal(raw, &u); err != nil {
		return nil, err
	}
	return &AuthResponse{User: &u}, nil
}

/* -------------------------------------------------------------- sign in */

// SignInWithPassword signs a user in with an email address and password.
func (c *Client) SignInWithPassword(ctx context.Context, email, password string) (*Session, error) {
	return c.token(ctx, "password", map[string]any{"email": email, "password": password})
}

// SignInWithPhone signs a user in with a phone number and password.
func (c *Client) SignInWithPhone(ctx context.Context, phone, password string) (*Session, error) {
	return c.token(ctx, "password", map[string]any{"phone": phone, "password": password})
}

// RefreshSession trades a refresh token for a new session. A refresh token
// is used once: keep the new session's.
func (c *Client) RefreshSession(ctx context.Context, refreshToken string) (*Session, error) {
	return c.token(ctx, "refresh_token", map[string]any{"refresh_token": refreshToken})
}

// ExchangeCodeForSession finishes an OAuth sign-in started with PKCE: code
// is the "code" the redirect brought back, verifier the one OAuthURL made.
func (c *Client) ExchangeCodeForSession(ctx context.Context, code, verifier string) (*Session, error) {
	return c.token(ctx, "pkce", map[string]any{"auth_code": code, "code_verifier": verifier})
}

func (c *Client) token(ctx context.Context, grant string, body map[string]any) (*Session, error) {
	var s Session
	// Signing in never acts as a user: only the API key goes along.
	if _, err := c.do(ctx, http.MethodPost, "token", url.Values{"grant_type": {grant}}, body, &s, c.cfg.Key); err != nil {
		return nil, err
	}
	return &s, nil
}

// OAuthOptions are the options of OAuthURL.
type OAuthOptions struct {
	// RedirectTo is where the user comes back to; it must be in the
	// project's list of allowed addresses.
	RedirectTo string
	// Scopes asks the provider for more, space separated.
	Scopes string
	// QueryParams are passed on to the provider.
	QueryParams map[string]string
	// SkipPKCE leaves PKCE out: the session then comes back in the
	// address's fragment, which only a browser can read. A server wants PKCE.
	SkipPKCE bool
}

// OAuthURL returns the address to send a user to for signing in with a
// provider ("google"), and the PKCE verifier to keep until they come back
// (then ExchangeCodeForSession).
func (c *Client) OAuthURL(provider string, opts *OAuthOptions) (authURL, verifier string, err error) {
	if opts == nil {
		opts = &OAuthOptions{}
	}
	q := url.Values{"provider": {provider}}
	if opts.RedirectTo != "" {
		q.Set("redirect_to", opts.RedirectTo)
	}
	if opts.Scopes != "" {
		q.Set("scopes", opts.Scopes)
	}
	for k, v := range opts.QueryParams {
		q.Set(k, v)
	}
	if !opts.SkipPKCE {
		verifier, err = newVerifier()
		if err != nil {
			return "", "", err
		}
		sum := sha256.Sum256([]byte(verifier))
		q.Set("code_challenge", base64.RawURLEncoding.EncodeToString(sum[:]))
		q.Set("code_challenge_method", "s256")
	}
	return c.cfg.URL("authorize", q), verifier, nil
}

func newVerifier() (string, error) {
	b := make([]byte, 56)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// VerifyOTPParams say which one-time code or link token to verify.
type VerifyOTPParams struct {
	// Type is "signup", "invite", "magiclink", "recovery", "email_change"
	// or "email".
	Type string `json:"type"`
	// Email and Token: a code sent by email. Or TokenHash alone: the
	// hashed_token of a link (Admin.GenerateLink).
	Email     string `json:"email,omitempty"`
	Phone     string `json:"phone,omitempty"`
	Token     string `json:"token,omitempty"`
	TokenHash string `json:"token_hash,omitempty"`
}

// VerifyOTP checks a one-time code or link token and signs the user in.
func (c *Client) VerifyOTP(ctx context.Context, p VerifyOTPParams) (*AuthResponse, error) {
	var raw json.RawMessage
	if _, err := c.do(ctx, http.MethodPost, "verify", nil, p, &raw, c.cfg.Key); err != nil {
		return nil, err
	}
	return decodeAuthResponse(raw)
}

/* ---------------------------------------------------------------- users */

// GetUser returns the user an access token belongs to, checked by the
// project: what a server does with the token a request brought.
func (c *Client) GetUser(ctx context.Context, accessToken string) (*User, error) {
	var u User
	if _, err := c.do(ctx, http.MethodGet, "user", nil, nil, &u, accessToken); err != nil {
		return nil, err
	}
	return &u, nil
}

// UserAttributes are what UpdateUser changes; empty fields stay.
type UserAttributes struct {
	Email    string         `json:"email,omitempty"`
	Phone    string         `json:"phone,omitempty"`
	Password string         `json:"password,omitempty"`
	Nonce    string         `json:"nonce,omitempty"`
	Data     map[string]any `json:"data,omitempty"`
}

// UpdateUser changes the signed-in user.
func (c *Client) UpdateUser(ctx context.Context, accessToken string, attrs UserAttributes) (*User, error) {
	var u User
	if _, err := c.do(ctx, http.MethodPut, "user", nil, attrs, &u, accessToken); err != nil {
		return nil, err
	}
	return &u, nil
}

// SignOut ends the session of accessToken. scope is "local" (this session,
// the default), "global" (all the user's sessions) or "others".
func (c *Client) SignOut(ctx context.Context, accessToken string, scope ...string) error {
	q := url.Values{}
	if len(scope) > 0 && scope[0] != "" {
		q.Set("scope", scope[0])
	}
	_, err := c.do(ctx, http.MethodPost, "logout", q, nil, nil, accessToken)
	return err
}

/* ------------------------------------------------------------------ MFA */

// TOTPEnrollment is a new, unverified TOTP factor and what an
// authenticator app needs to add it.
type TOTPEnrollment struct {
	ID           string `json:"id"`
	Type         string `json:"type"`
	FriendlyName string `json:"friendly_name"`
	TOTP         struct {
		QRCode string `json:"qr_code"`
		Secret string `json:"secret"`
		URI    string `json:"uri"`
	} `json:"totp"`
}

// MFAEnroll adds a TOTP factor to the signed-in user; it counts once
// verified with MFAChallengeAndVerify.
func (c *Client) MFAEnroll(ctx context.Context, accessToken, friendlyName, issuer string) (*TOTPEnrollment, error) {
	var out TOTPEnrollment
	body := map[string]string{"factor_type": "totp", "friendly_name": friendlyName, "issuer": issuer}
	if _, err := c.do(ctx, http.MethodPost, "factors", nil, body, &out, accessToken); err != nil {
		return nil, err
	}
	return &out, nil
}

// MFAChallenge starts checking a factor; the answer's "id" goes to MFAVerify.
func (c *Client) MFAChallenge(ctx context.Context, accessToken, factorID string) (challengeID string, err error) {
	var out struct {
		ID string `json:"id"`
	}
	_, err = c.do(ctx, http.MethodPost, "factors/"+url.PathEscape(factorID)+"/challenge", nil, struct{}{}, &out, accessToken)
	return out.ID, err
}

// MFAVerify checks a code from the authenticator app. The session it
// returns is at aal2.
func (c *Client) MFAVerify(ctx context.Context, accessToken, factorID, challengeID, code string) (*Session, error) {
	var s Session
	body := map[string]string{"challenge_id": challengeID, "code": code}
	if _, err := c.do(ctx, http.MethodPost, "factors/"+url.PathEscape(factorID)+"/verify", nil, body, &s, accessToken); err != nil {
		return nil, err
	}
	return &s, nil
}

// MFAChallengeAndVerify is MFAChallenge then MFAVerify.
func (c *Client) MFAChallengeAndVerify(ctx context.Context, accessToken, factorID, code string) (*Session, error) {
	ch, err := c.MFAChallenge(ctx, accessToken, factorID)
	if err != nil {
		return nil, err
	}
	return c.MFAVerify(ctx, accessToken, factorID, ch, code)
}

// MFAUnenroll removes a factor of the signed-in user.
func (c *Client) MFAUnenroll(ctx context.Context, accessToken, factorID string) error {
	_, err := c.do(ctx, http.MethodDelete, "factors/"+url.PathEscape(factorID), nil, nil, nil, accessToken)
	return err
}

/* ---------------------------------------------------------------- admin */

// Admin manages the project's users. It needs the service_role key: never
// use it where users can see the key.
func (c *Client) Admin() *Admin { return &Admin{c: c} }

// Admin is the administrator's part of the Auth API.
type Admin struct{ c *Client }

func (a *Admin) do(ctx context.Context, method, path string, q url.Values, body, out any) (*http.Response, error) {
	return a.c.do(ctx, method, path, q, body, out, a.c.cfg.Key)
}

// AdminUserAttributes are what CreateUser sets and UpdateUserByID changes;
// nil fields are left out.
type AdminUserAttributes struct {
	Email        *string        `json:"email,omitempty"`
	Phone        *string        `json:"phone,omitempty"`
	Password     *string        `json:"password,omitempty"`
	EmailConfirm *bool          `json:"email_confirm,omitempty"`
	PhoneConfirm *bool          `json:"phone_confirm,omitempty"`
	UserMetadata map[string]any `json:"user_metadata,omitempty"`
	AppMetadata  map[string]any `json:"app_metadata,omitempty"`
	// BanDuration such as "24h", or "none" to lift a ban.
	BanDuration *string `json:"ban_duration,omitempty"`
}

// CreateUser adds a user.
func (a *Admin) CreateUser(ctx context.Context, attrs AdminUserAttributes) (*User, error) {
	var u User
	if _, err := a.do(ctx, http.MethodPost, "admin/users", nil, attrs, &u); err != nil {
		return nil, err
	}
	return &u, nil
}

// UserPage is a page of ListUsers.
type UserPage struct {
	Users    []User
	Total    int
	NextPage int // 0 on the last page
	LastPage int
}

// ListUsers returns a page of users, newest first. page counts from 1;
// perPage 0 is the server's default (50).
func (a *Admin) ListUsers(ctx context.Context, page, perPage int) (*UserPage, error) {
	q := url.Values{}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	if perPage > 0 {
		q.Set("per_page", strconv.Itoa(perPage))
	}
	var out struct {
		Users []User `json:"users"`
	}
	res, err := a.do(ctx, http.MethodGet, "admin/users", q, nil, &out)
	if err != nil {
		return nil, err
	}
	p := &UserPage{Users: out.Users}
	p.Total, _ = strconv.Atoi(res.Header.Get("X-Total-Count"))
	for _, part := range strings.Split(res.Header.Get("Link"), ",") {
		u, rel, ok := strings.Cut(part, ";")
		if !ok {
			continue
		}
		u = strings.Trim(strings.TrimSpace(u), "<>")
		parsed, err := url.Parse(u)
		if err != nil {
			continue
		}
		n, _ := strconv.Atoi(parsed.Query().Get("page"))
		switch {
		case strings.Contains(rel, `"next"`):
			p.NextPage = n
		case strings.Contains(rel, `"last"`):
			p.LastPage = n
		}
	}
	return p, nil
}

// GetUserByID returns a user.
func (a *Admin) GetUserByID(ctx context.Context, id string) (*User, error) {
	var u User
	if _, err := a.do(ctx, http.MethodGet, "admin/users/"+url.PathEscape(id), nil, nil, &u); err != nil {
		return nil, err
	}
	return &u, nil
}

// UpdateUserByID changes a user.
func (a *Admin) UpdateUserByID(ctx context.Context, id string, attrs AdminUserAttributes) (*User, error) {
	var u User
	if _, err := a.do(ctx, http.MethodPut, "admin/users/"+url.PathEscape(id), nil, attrs, &u); err != nil {
		return nil, err
	}
	return &u, nil
}

// DeleteUser removes a user and what is theirs that cascades.
func (a *Admin) DeleteUser(ctx context.Context, id string) error {
	_, err := a.do(ctx, http.MethodDelete, "admin/users/"+url.PathEscape(id), nil, nil, nil)
	return err
}

// GenerateLinkParams say what link to make.
type GenerateLinkParams struct {
	// Type is "signup", "invite", "magiclink" or "recovery".
	Type       string         `json:"type"`
	Email      string         `json:"email"`
	Password   string         `json:"password,omitempty"`
	Data       map[string]any `json:"data,omitempty"`
	RedirectTo string         `json:"redirect_to,omitempty"`
}

// GeneratedLink is a link made by GenerateLink, for the program to send
// itself (with its own mail service).
type GeneratedLink struct {
	User             *User
	ActionLink       string `json:"action_link"`
	EmailOTP         string `json:"email_otp"`
	HashedToken      string `json:"hashed_token"`
	VerificationType string `json:"verification_type"`
	RedirectTo       string `json:"redirect_to"`
}

// GenerateLink makes a sign-up, invite, magic or recovery link without
// sending any email.
func (a *Admin) GenerateLink(ctx context.Context, p GenerateLinkParams) (*GeneratedLink, error) {
	var raw json.RawMessage
	if _, err := a.do(ctx, http.MethodPost, "admin/generate_link", nil, p, &raw); err != nil {
		return nil, err
	}
	var out GeneratedLink
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	var u User
	if json.Unmarshal(raw, &u) == nil && u.ID != "" {
		out.User = &u
	}
	return &out, nil
}

// ListFactors returns a user's second factors.
func (a *Admin) ListFactors(ctx context.Context, userID string) ([]Factor, error) {
	var out []Factor
	_, err := a.do(ctx, http.MethodGet, "admin/users/"+url.PathEscape(userID)+"/factors", nil, nil, &out)
	return out, err
}

// DeleteFactor removes a user's second factor.
func (a *Admin) DeleteFactor(ctx context.Context, userID, factorID string) error {
	_, err := a.do(ctx, http.MethodDelete, "admin/users/"+url.PathEscape(userID)+"/factors/"+url.PathEscape(factorID), nil, nil, nil)
	return err
}
