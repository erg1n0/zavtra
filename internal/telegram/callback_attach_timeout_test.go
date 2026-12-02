package telegram

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

// TestAPICallbackTransportClientTimeout covers the callback calls the menu path
// makes when attach or acknowledgement responses are slow. The shared client
// deadline must surface as a transport failure instead of a Telegram status, so
// the handler treats the attach as unconfirmed and never retries it.
func TestAPICallbackTransportClientTimeout(t *testing.T) {
	server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	})
	api, err := NewAPI(server.URL, "secret-token", &http.Client{Timeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("new api: %v", err)
	}

	cases := []struct {
		name string
		call func(context.Context) error
	}{
		{
			name: "attach keyboard",
			call: func(ctx context.Context) error {
				return api.EditMessageReplyMarkup(ctx, 42, 77, nil)
			},
		},
		{
			name: "answer callback",
			call: func(ctx context.Context) error {
				return api.AnswerCallbackQuery(ctx, "cb-1", "")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(context.Background())
			if err == nil {
				t.Fatal("expected a client timeout")
			}
			var transportErr *transportError
			if !errors.As(err, &transportErr) || transportErr.Category != networkClassTimeout {
				t.Fatalf("error = %v, want transport category %q", err, networkClassTimeout)
			}
			if got := ClassifyEdit(err); got != EditFailureTransport {
				t.Fatalf("class = %q, want %q (error %v)", got, EditFailureTransport, err)
			}
		})
	}
}
