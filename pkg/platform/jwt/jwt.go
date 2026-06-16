// Package jwt provides signing and verification of access tokens.
//
// Configuration uses functional options; WithSecret is required:
//
//	tm := jwt.NewTokenManager(
//		jwt.WithSecret(cfg.Secret),
//		jwt.WithIssuer("my-service"),
//		jwt.WithAccessTTL(15*time.Minute),
//	)
package jwt

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var ErrInvalidToken = errors.New("jwt: invalid token")

// Claims are the application claims embedded in access tokens.
type Claims struct {
	UserID    string `json:"uid"`
	SessionID string `json:"sid"`
	jwt.RegisteredClaims
}

// Config holds the token manager settings.
type Config struct {
	Secret     string
	Issuer     string
	AccessTTL  time.Duration
	RefreshTTL time.Duration
}

func defaultConfig() Config {
	return Config{
		AccessTTL:  15 * time.Minute,
		RefreshTTL: 720 * time.Hour,
	}
}

// Option overrides a default Config value.
type Option func(*Config)

// WithSecret sets the HS256 signing secret (required).
func WithSecret(secret string) Option { return func(c *Config) { c.Secret = secret } }

// WithIssuer sets the token issuer claim.
func WithIssuer(issuer string) Option { return func(c *Config) { c.Issuer = issuer } }

// WithAccessTTL sets the access token lifetime.
func WithAccessTTL(d time.Duration) Option { return func(c *Config) { c.AccessTTL = d } }

// WithRefreshTTL sets the refresh token lifetime.
func WithRefreshTTL(d time.Duration) Option { return func(c *Config) { c.RefreshTTL = d } }

// TokenManager signs and verifies access tokens. Usecases depend on this
// concrete type via the small interfaces they define themselves.
type TokenManager struct {
	secret     []byte
	issuer     string
	accessTTL  time.Duration
	refreshTTL time.Duration
}

// NewTokenManager builds a TokenManager from the given options. WithSecret is
// required; a nil/empty secret produces a manager that fails to sign/verify.
func NewTokenManager(opts ...Option) *TokenManager {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	return &TokenManager{
		secret:     []byte(cfg.Secret),
		issuer:     cfg.Issuer,
		accessTTL:  cfg.AccessTTL,
		refreshTTL: cfg.RefreshTTL,
	}
}

func (m *TokenManager) AccessTTL() time.Duration  { return m.accessTTL }
func (m *TokenManager) RefreshTTL() time.Duration { return m.refreshTTL }

// SignAccessToken issues a signed HS256 access token for the given user/session.
func (m *TokenManager) SignAccessToken(userID, sessionID string) (string, error) {
	now := time.Now()
	claims := Claims{
		UserID:    userID,
		SessionID: sessionID,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    m.issuer,
			Subject:   userID,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(m.accessTTL)),
		},
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(m.secret)
	if err != nil {
		return "", fmt.Errorf("jwt: sign: %w", err)
	}
	return token, nil
}

// VerifyAccessToken parses and validates a token, returning its claims.
func (m *TokenManager) VerifyAccessToken(tokenString string) (*Claims, error) {
	claims := &Claims{}
	token, err := jwt.ParseWithClaims(tokenString, claims,
		func(t *jwt.Token) (any, error) { return m.secret, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(m.issuer),
		jwt.WithExpirationRequired(),
	)
	if err != nil || !token.Valid {
		return nil, ErrInvalidToken
	}
	return claims, nil
}
