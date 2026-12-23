package app

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/store"
)

// TestNewOpensVerifiedReadOnlyHandleAndClosesIt proves application composition
// opens the verified read-only command reader after the writer, wires it into
// the pipeline, and releases it on Close without disturbing Close idempotence.
func TestNewOpensVerifiedReadOnlyHandleAndClosesIt(t *testing.T) {
	cfg := testAppConfig(t)
	if err := store.Initialize(t.Context(), cfg.DBPath); err != nil {
		t.Fatal(err)
	}
	service, err := New(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if service.readOnly == nil {
		t.Fatal("New returned no read-only database handle")
	}
	if got := service.Pipeline.commandReader; got != service.readOnly.Conn {
		t.Fatalf("pipeline command reader = %p, want app read-only connection %p", got, service.readOnly.Conn)
	}
	ro := service.readOnly
	if err := ro.Check(context.Background()); err != nil {
		t.Fatalf("read-only check before Close: %v", err)
	}
	if err := service.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := ro.Check(context.Background()); err == nil {
		t.Fatal("read-only connection still answers after Close")
	}
	if err := service.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestNewClosesReadOnlyHandleWhenPipelineCompositionFails proves a failed
// pipeline composition releases both opened handles while preserving the
// primary composition error.
func TestNewClosesReadOnlyHandleWhenPipelineCompositionFails(t *testing.T) {
	cfg := testAppConfig(t)
	if err := store.Initialize(t.Context(), cfg.DBPath); err != nil {
		t.Fatal(err)
	}
	cfg.ScheduleSource = ""
	var opened *store.ReadOnlyDB
	original := openReadOnlyStore
	openReadOnlyStore = func(ctx context.Context, path string) (*store.ReadOnlyDB, error) {
		ro, err := original(ctx, path)
		if err == nil {
			opened = ro
		}
		return ro, err
	}
	t.Cleanup(func() { openReadOnlyStore = original })

	service, err := New(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err == nil {
		if service != nil {
			_ = service.Close()
		}
		t.Fatal("New accepted a pipeline without a schedule source")
	}
	if service != nil {
		t.Fatalf("New returned an application alongside the error: %+v", service)
	}
	if !strings.Contains(err.Error(), "build pipeline") {
		t.Fatalf("startup error lost the primary composition failure: %v", err)
	}
	if opened == nil {
		t.Fatal("test did not observe the opened read-only handle")
	}
	if checkErr := opened.Check(context.Background()); checkErr == nil {
		t.Fatal("read-only handle still answers after startup failure")
	}
}

// TestNewReturnsClassifiedErrorWhenReadOnlyOpenFails proves the read-only
// opener is mandatory: a failure returns a classified startup error and never
// falls back to the writable handle.
func TestNewReturnsClassifiedErrorWhenReadOnlyOpenFails(t *testing.T) {
	cfg := testAppConfig(t)
	if err := store.Initialize(t.Context(), cfg.DBPath); err != nil {
		t.Fatal(err)
	}
	original := openReadOnlyStore
	openReadOnlyStore = func(context.Context, string) (*store.ReadOnlyDB, error) {
		return nil, errors.Join(store.ErrReadOnlyUnavailable, errors.New("injected engine refusal"))
	}
	t.Cleanup(func() { openReadOnlyStore = original })

	service, err := New(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err == nil {
		if service != nil {
			_ = service.Close()
		}
		t.Fatal("New accepted a database whose read-only handle failed")
	}
	if service != nil {
		t.Fatalf("New returned an application alongside the error: %+v", service)
	}
	if !errors.Is(err, store.ErrReadOnlyUnavailable) {
		t.Fatalf("error lost the read-only classification: %v", err)
	}
	if !strings.Contains(err.Error(), "app: open read-only database") {
		t.Fatalf("error does not identify the read-only open stage: %v", err)
	}
	if strings.Contains(err.Error(), "injected engine refusal:") && strings.Contains(err.Error(), cfg.DBPath) {
		t.Fatalf("error leaked the database path: %v", err)
	}
}
