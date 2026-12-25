// Package validator memeriksa bentuk input dan menghasilkan error berkode bisnis.
package validator

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/go-playground/validator/v10"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

var (
	ErrInvalidField = apperror.New(apperror.KindInvalid, apperror.CodeRequestField, apperror.ClientCodeRequest)

	validate = newValidate()
)

func newValidate() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(f reflect.StructField) string {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		return name
	})
	return v
}

// Validate mengisi data error dengan nama field dan aturan yang dilanggar.
func Validate(input any) error {
	err := validate.Struct(input)
	if err == nil {
		return nil
	}

	var fields validator.ValidationErrors
	if !errors.As(err, &fields) {
		return fmt.Errorf("validator: %w", err)
	}
	data := map[string]string{}
	for _, field := range fields {
		_, path, _ := strings.Cut(field.Namespace(), ".")
		data[path] = field.Tag()
	}
	return ErrInvalidField.WithData(data).WithCause(err)
}
