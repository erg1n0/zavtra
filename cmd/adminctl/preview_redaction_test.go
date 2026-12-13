package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"energy-mk/internal/telegram"
)

func TestPreviewSendFailureNeverEchoesUpstream(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("wrapped: %w", &telegram.APIError{Description: "ATTACK\nINJECT"}), "rejected by the Bot API"},
		{errors.New("ATTACK\nINJECT"), "uncertain outcome (the API may or may not have received it)"},
	} {
		if got := previewSendFailure(tc.err); got != tc.want {
			t.Fatalf("failure classification = %q, want %q", got, tc.want)
		}
	}
}

func TestPreviewRejectsUntrustedConfigWithoutEcho(t *testing.T) {
	path := filepath.Join(t.TempDir(), "preview.json")
	if err := os.WriteFile(path, []byte(`{"db_path":"x","region":"r","operator":"o","queue":"q","message":"ATTACK\nINJECT"}`), 0600); err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	code := runPreview(context.Background(), []string{"-config", path}, func(string) string { return "" }, &strings.Builder{}, &stderr, Dependencies{})
	if code != 2 || strings.Contains(stderr.String(), "ATTACK") || strings.Contains(stderr.String(), "INJECT") {
		t.Fatalf("unsafe config rejection: exit %d, stderr %q", code, stderr.String())
	}
}
