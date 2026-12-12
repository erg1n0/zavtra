package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// NotificationInspection is a privileged local operator read surface. Access is
// governed by host database-file permissions, not application support roles.
// It exposes neither SQL execution nor the underlying dedicated connection.
// Callers own Close and handle returned errors at their logging boundary.
type NotificationInspection struct{ reader *ReadOnlyDB }

// OpenNotificationInspection opens an explicitly selected existing local database
// without migrations or environment-variable defaults. Connection options are
// not accepted as part of the filename. The connection is verified query-only
// at open and by the bounded store queries before and after each page.
// These OS-privileged reads do not create application support audit records.
func OpenNotificationInspection(ctx context.Context, path string) (*NotificationInspection, error) {
	if path == "" || strings.ContainsAny(path, "?#") {
		return nil, errors.New("notification inspection requires a local database filename without connection options")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve notification database: %w", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat notification database: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("notification inspection requires a regular database file")
	}
	reader, err := OpenReadOnly(ctx, path)
	if err != nil {
		return nil, err
	}
	return &NotificationInspection{reader: reader}, nil
}

func (r *NotificationInspection) Close() error { return r.reader.Close() }

func (r *NotificationInspection) LifecyclePage(ctx context.Context, f NotificationFilter, c *NotificationCursor) (NotificationLifecyclePage, error) {
	return r.reader.NotificationLifecyclePage(ctx, f, c)
}

func (r *NotificationInspection) SuppressionPage(ctx context.Context, f NotificationFilter, c *NotificationCursor) (NotificationSuppressionPage, error) {
	return r.reader.NotificationSuppressionPage(ctx, f, c)
}

func (r *NotificationInspection) AttemptPage(ctx context.Context, f NotificationFilter, c *NotificationCursor) (NotificationAttemptPage, error) {
	return r.reader.NotificationAttemptPage(ctx, f, c)
}
