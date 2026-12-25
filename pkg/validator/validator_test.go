package validator

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

type (
	createRequest struct {
		Name string `json:"name" validate:"required,max=100"`
	}

	getRequest struct {
		ID string `json:"id" validate:"required,uuid"`
	}
)

func TestValidate(t *testing.T) {
	tests := map[string]struct {
		input any
		want  map[string]string
	}{
		"valid":       {createRequest{Name: "Budi"}, nil},
		"missing":     {createRequest{}, map[string]string{"name": "required"}},
		"too long":    {createRequest{Name: strings.Repeat("a", 101)}, map[string]string{"name": "max"}},
		"not a UUID":  {getRequest{ID: "42"}, map[string]string{"id": "uuid"}},
		"max in rune": {createRequest{Name: strings.Repeat("é", 100)}, nil},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			err := Validate(tt.input)
			if tt.want == nil {
				if err != nil {
					t.Errorf("err = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidField) || !maps.Equal(apperror.From(err).Data, tt.want) {
				t.Errorf("err = %v, data = %v; want %v", err, apperror.From(err).Data, tt.want)
			}
		})
	}
}
