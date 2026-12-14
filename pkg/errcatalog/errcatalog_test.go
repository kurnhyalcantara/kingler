package errcatalog

import (
	"context"
	"strings"
	"testing"
)

func TestStaticLookupOrder(t *testing.T) {
	cat := Static{
		Feature: map[string]map[string]Message{
			"/auth.v1.Auth/Login": {"E1": {Title: "feature title", Desc: "feature desc"}},
		},
		General: map[string]Message{
			"E1": {Title: "general title", Desc: "general desc"},
			"E2": {Title: "general2", Desc: "general2 desc"},
		},
	}
	ctx := context.Background()

	if got := cat.Lookup(ctx, "/auth.v1.Auth/Login", "E1"); got.Title != "feature title" {
		t.Fatalf("feature entry must win, got %+v", got)
	}
	if got := cat.Lookup(ctx, "/auth.v1.Auth/Other", "E1"); got.Title != "general title" {
		t.Fatalf("general entry expected, got %+v", got)
	}
	if got := cat.Lookup(ctx, "", "E2"); got.Title != "general2" {
		t.Fatalf("general entry expected, got %+v", got)
	}
}

func TestStaticLookupFallbacks(t *testing.T) {
	ctx := context.Background()

	got := Static{}.Lookup(ctx, "f", "ERR-X")
	if got.Title == "" || !strings.Contains(got.Desc, "ERR-X") {
		t.Fatalf("built-in fallback must name the code, got %+v", got)
	}

	custom := Static{Default: Message{Title: "oops", Desc: "try later"}}
	if got := custom.Lookup(ctx, "f", "ERR-X"); got.Title != "oops" {
		t.Fatalf("custom default expected, got %+v", got)
	}
}
