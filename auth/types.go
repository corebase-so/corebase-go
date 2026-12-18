package auth

import (
	"encoding/json"
	"time"
)

// User is a user of the project.
type User struct {
	ID                 string          `json:"id"`
	Aud                string          `json:"aud"`
	Role               string          `json:"role"`
	Email              string          `json:"email"`
	EmailConfirmedAt   *time.Time      `json:"email_confirmed_at,omitempty"`
	Phone              string          `json:"phone"`
	PhoneConfirmedAt   *time.Time      `json:"phone_confirmed_at,omitempty"`
	ConfirmedAt        *time.Time      `json:"confirmed_at,omitempty"`
	ConfirmationSentAt *time.Time      `json:"confirmation_sent_at,omitempty"`
	LastSignInAt       *time.Time      `json:"last_sign_in_at,omitempty"`
	AppMetadata        json.RawMessage `json:"app_metadata,omitempty"`
	UserMetadata       json.RawMessage `json:"user_metadata,omitempty"`
	Identities         []Identity      `json:"identities,omitempty"`
	Factors            []Factor        `json:"factors,omitempty"`
	CreatedAt          *time.Time      `json:"created_at,omitempty"`
	UpdatedAt          *time.Time      `json:"updated_at,omitempty"`
	BannedUntil        *time.Time      `json:"banned_until,omitempty"`
	IsAnonymous        bool            `json:"is_anonymous"`
}

// Identity is a way a user signs in: email, google, ...
type Identity struct {
	IdentityID   string          `json:"identity_id"`
	ID           string          `json:"id"`
	UserID       string          `json:"user_id"`
	IdentityData json.RawMessage `json:"identity_data,omitempty"`
	Provider     string          `json:"provider"`
	Email        string          `json:"email,omitempty"`
	LastSignInAt *time.Time      `json:"last_sign_in_at,omitempty"`
	CreatedAt    *time.Time      `json:"created_at,omitempty"`
	UpdatedAt    *time.Time      `json:"updated_at,omitempty"`
}

// Factor is a second factor of a user (TOTP).
type Factor struct {
	ID           string    `json:"id"`
	FriendlyName string    `json:"friendly_name,omitempty"`
	FactorType   string    `json:"factor_type"`
	Status       string    `json:"status"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// Session is a signed-in user's tokens.
type Session struct {
	AccessToken          string `json:"access_token"`
	TokenType            string `json:"token_type"`
	ExpiresIn            int64  `json:"expires_in"`
	ExpiresAt            int64  `json:"expires_at"`
	RefreshToken         string `json:"refresh_token"`
	User                 *User  `json:"user"`
	ProviderToken        string `json:"provider_token,omitempty"`
	ProviderRefreshToken string `json:"provider_refresh_token,omitempty"`
}

// Expiry is when the access token stops being accepted.
func (s *Session) Expiry() time.Time { return time.Unix(s.ExpiresAt, 0) }

// AuthResponse is what signing up or verifying returns: a user, and a
// session when the user is signed in at once (no confirmation needed).
type AuthResponse struct {
	User    *User
	Session *Session
}

// Error is an error answered by Auth.
type Error struct {
	Status  int    `json:"code"`
	Code    string `json:"error_code"`
	Message string `json:"msg"`
}

func (e *Error) Error() string {
	if e.Code != "" {
		return "auth: " + e.Code + ": " + e.Message
	}
	return "auth: " + e.Message
}
