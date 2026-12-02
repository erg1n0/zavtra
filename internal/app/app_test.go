package app

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/config"
)

func testAppConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{
		ScheduleSource:     config.ScheduleSourceMiyinvertor,
		DBPath:             filepath.Join(t.TempDir(), "app.db"),
		TelegramBotToken:   "123:test-token",
		SessionKey:         "test-session-key-with-sufficient-entropy",
		TOTPEncryptionKey:  "test-totp-encryption-key-32-bytes",
		AdminTransport:     config.AdminTransportLoopback,
		PollInterval:       5 * time.Minute,
		EvalInterval:       time.Minute,
		FetchRecency:       15 * time.Minute,
		MaxPublicationAge:  24 * time.Hour,
		RestorationWindow:  15 * time.Minute,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		MinAggregateGroup:  5,
		GlobalSendPerSec:   25,
		ChatSendPerSec:     1,
	}
}

func TestNewBuildsPipelineAndConsoleAgainstMigratedDatabase(t *testing.T) {
	cfg := testAppConfig(t)

	service, err := New(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = service.Close() })

	if service.Pipeline == nil {
		t.Fatal("New returned no pipeline")
	}
	if service.Admin == nil {
		t.Fatal("New returned no admin handler")
	}

	db := service.DB()
	if db == nil {
		t.Fatal("New returned no database handle")
	}
	var applied int
	if err := db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM schema_migrations`).Scan(&applied); err != nil {
		t.Fatalf("read migration ledger: %v", err)
	}
	if applied == 0 {
		t.Fatal("database was not migrated")
	}
}

func TestCloseReleasesPipelineAndDatabaseAndIsIdempotent(t *testing.T) {
	cfg := testAppConfig(t)
	service, err := New(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	db := service.DB()

	if err := service.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := service.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := db.PingContext(context.Background()); err == nil {
		t.Fatal("database still answers after Close")
	}
}

func TestNewFailsCleanlyWhenDatabaseCannotBeOpened(t *testing.T) {
	cfg := testAppConfig(t)
	cfg.DBPath = filepath.Join(t.TempDir(), "missing", "nested", "energy.db")

	service, err := New(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err == nil {
		if service != nil {
			_ = service.Close()
		}
		t.Fatal("New accepted an unusable database path")
	}
	if service != nil {
		t.Fatalf("New returned an application alongside the error: %+v", service)
	}
	if !strings.Contains(err.Error(), "open database") {
		t.Fatalf("error does not describe the database failure: %v", err)
	}
}
