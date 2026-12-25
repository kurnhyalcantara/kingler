// Package authuser memuat konteks pengguna yang diteruskan API Gateway.
package authuser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

const (
	Header      = "X-Authenticated-User"
	MetadataKey = "x-authenticated-user"
)

type (
	User struct {
		IdentityID  string   `json:"identity_id"`
		CorporateID string   `json:"corporate_id"`
		SessionID   string   `json:"session_id"`
		DeviceID    string   `json:"device_id"`
		Aud         []string `json:"aud"`
		AAL         string   `json:"aal"`
		AMR         []string `json:"amr"`
		Roles       []string `json:"roles"`

		raw string
	}

	contextKey struct{}
)

var ErrInvalid = apperror.New(apperror.KindUnauthenticated, apperror.CodeSystem, apperror.ClientCodeSystem)

// Parse menolak konteks yang tidak ada, lebih dari satu, atau tanpa identity_id.
func Parse(values []string) (user User, err error) {
	if len(values) != 1 {
		err = ErrInvalid.WithCause(fmt.Errorf("authuser: want exactly 1 value, got %d", len(values)))
		return
	}

	var parsed User
	err = json.Unmarshal([]byte(values[0]), &parsed)
	if err != nil {
		err = ErrInvalid.WithCause(fmt.Errorf("authuser: %w", err))
		return
	}
	if parsed.IdentityID == "" {
		err = ErrInvalid.WithCause(errors.New("authuser: identity_id is empty"))
		return
	}

	user = parsed
	user.raw = values[0]
	return
}

// Raw adalah JSON asli dari gateway, untuk diteruskan ke service lain tanpa diubah.
func (u User) Raw() string { return u.raw }

func NewContext(ctx context.Context, user User) context.Context {
	return context.WithValue(ctx, contextKey{}, user)
}

func FromContext(ctx context.Context) (user User, ok bool) {
	user, ok = ctx.Value(contextKey{}).(User)
	return
}
