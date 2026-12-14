// Package errcatalog resolves response codes (business error codes and the
// success code "00") to the human-readable title and description shown to
// end users. It is transport-agnostic and
// free of infrastructure: Static serves a fixed in-memory catalog, and
// consumers may implement Catalog over a database or cache.
package errcatalog

import "context"

// Message is the user-facing text for a response code.
type Message struct {
	Title string
	Desc  string
}

// Catalog resolves a business code, optionally scoped to a feature (for
// gRPC, the full method name). Lookup never fails: implementations must
// return a usable fallback Message for unknown codes.
type Catalog interface {
	Lookup(ctx context.Context, feature, code string) Message
}

// Static is an in-memory Catalog. Resolution order: feature-specific entry,
// then general entry, then Default (or a built-in fallback naming the code).
type Static struct {
	// Feature maps feature -> code -> message.
	Feature map[string]map[string]Message
	// General maps code -> message for codes shared by all features.
	General map[string]Message
	// Default is returned for unknown codes. When zero, a generic message
	// that includes the code is used.
	Default Message
}

func (s Static) Lookup(_ context.Context, feature, code string) Message {
	if m, ok := s.Feature[feature][code]; ok {
		return m
	}
	if m, ok := s.General[code]; ok {
		return m
	}
	if s.Default != (Message{}) {
		return s.Default
	}
	return Message{Title: "Terjadi kesalahan", Desc: "Terjadi kesalahan (" + code + ")"}
}
