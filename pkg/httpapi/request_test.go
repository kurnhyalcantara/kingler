package httpapi

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kurnhyalcantara/kingler/pkg/validator"
)

func TestPreparingRequest(t *testing.T) {
	tests := map[string]struct {
		body string
		want error
	}{
		"valid":            {`{"name":"a"}`, nil},
		"trailing space":   {"{\"name\":\"a\"}\n", nil},
		"invalid field":    {`{"name":"abcdef"}`, validator.ErrInvalidField},
		"empty":            {"", ErrInvalidBody},
		"malformed":        {`{"name":`, ErrInvalidBody},
		"wrong type":       {`{"name":1}`, ErrInvalidBody},
		"second value":     {`{"name":"a"}{}`, ErrInvalidBody},
		"larger than 1 MB": {`{"name":"` + strings.Repeat("a", maxBodyBytes) + `"}`, ErrInvalidBody},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var dst struct {
				Name string `json:"name" validate:"required,max=5"`
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tt.body))
			err := PreparingRequest(req, &dst)
			if !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
			if tt.want == nil && dst.Name != "a" {
				t.Errorf("name = %q, want a", dst.Name)
			}
		})
	}
}
