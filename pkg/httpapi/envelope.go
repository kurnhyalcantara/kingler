package httpapi

import (
	"bytes"
	"encoding/json"
	"mime"
	"net/http"
	"strconv"
)

// Envelope completes the success envelope of every successful response, so
// handlers only produce the payload.
//
// A handler answers with a JSON object whose "data" member holds the payload
// (the shape the OpenAPI contract declares, e.g. an oapi-codegen strict
// response with only Data set). Envelope sets code, code_client, title and
// detail on it, adds "data": {} when the handler sent no data, and forces
// HTTP 200. A 2xx response with an empty body (e.g. a handler answering 204)
// becomes the envelope with "data": {}.
//
// Error responses (status >= 300, or a problem document) and non-JSON
// successes pass through untouched. Envelope buffers successful bodies, so it
// is not suited to streaming responses.
func Envelope(rend Renderer) func(http.Handler) http.Handler {
	rend = rend.Defaults()
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bw := &bufferedWriter{ResponseWriter: w, header: http.Header{}}
			next.ServeHTTP(bw, r)
			bw.flush(rend, r)
		})
	}
}

// bufferedWriter holds the response until the handler returns, so the
// envelope can be completed with the route-scoped catalog message.
type bufferedWriter struct {
	http.ResponseWriter
	header http.Header
	status int
	body   bytes.Buffer
}

func (b *bufferedWriter) Header() http.Header { return b.header }

func (b *bufferedWriter) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}

func (b *bufferedWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	return b.body.Write(p)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (b *bufferedWriter) Unwrap() http.ResponseWriter { return b.ResponseWriter }

func (b *bufferedWriter) flush(rend Renderer, r *http.Request) {
	status := b.status
	if status == 0 {
		status = http.StatusOK
	}
	body := b.body.Bytes()

	if status >= 200 && status < 300 {
		if wrapped, ok := wrapSuccess(rend, r, b.header, body); ok {
			status, body = http.StatusOK, wrapped
			b.header.Set("Content-Type", JSONContentType)
			b.header.Set("Content-Length", strconv.Itoa(len(body)))
		}
	}

	dst := b.ResponseWriter.Header()
	for k, v := range b.header {
		dst[k] = v
	}
	b.ResponseWriter.WriteHeader(status)
	_, _ = b.ResponseWriter.Write(body)
}

// wrapSuccess returns the completed envelope, or false when the response is
// not a JSON object success the envelope applies to.
func wrapSuccess(rend Renderer, r *http.Request, header http.Header, body []byte) ([]byte, bool) {
	fields := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(body)) > 0 {
		mt, _, _ := mime.ParseMediaType(header.Get("Content-Type"))
		if mt != JSONContentType {
			return nil, false
		}
		if err := json.Unmarshal(body, &fields); err != nil {
			return nil, false // not a JSON object: leave it to the handler
		}
	}

	for k, v := range rend.successFields(r) {
		raw, _ := json.Marshal(v)
		fields[k] = raw
	}
	if data, ok := fields["data"]; !ok || string(data) == "null" {
		fields["data"] = json.RawMessage("{}")
	}

	out, err := json.Marshal(fields)
	if err != nil {
		return nil, false
	}
	return append(out, '\n'), true
}
