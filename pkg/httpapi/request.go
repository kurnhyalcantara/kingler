package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/validator"
)

const maxBodyBytes = 1 << 20

var ErrInvalidBody = apperror.New(apperror.KindInvalid, apperror.CodeRequestBody, apperror.ClientCodeRequest)

// PreparingRequest membaca body JSON ke dst, lalu memvalidasinya sesuai tag validate.
func PreparingRequest(r *http.Request, dst any) error {
	err := decodeJSON(r, dst)
	if err != nil {
		return err
	}
	return validator.Validate(dst)
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxBodyBytes))
	err := dec.Decode(dst)
	if err != nil {
		return ErrInvalidBody.WithCause(fmt.Errorf("decode body: %w", err))
	}
	_, err = dec.Token()
	if !errors.Is(err, io.EOF) {
		return ErrInvalidBody.WithCause(errors.New("decode body: unexpected data after the JSON value"))
	}
	return nil
}
