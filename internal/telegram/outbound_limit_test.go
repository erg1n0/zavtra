package telegram

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"unicode/utf16"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

func testUTF16CodeUnits(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// TestSendMessageResultEnforcesUTF16LimitBeforeTheRequest covers change task
// 4.3: the escaped HTML body is counted in UTF-16 code units, rejected above
// 4096 with the typed sentinel before any HTTP exchange, and never truncated.
func TestSendMessageResultEnforcesUTF16LimitBeforeTheRequest(t *testing.T) {
	okHandler := func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1,"chat":{"id":42,"type":"private"},"date":1}}`))
	}
	cases := []struct {
		name string
		text string
		send bool
	}{
		{"4096 ASCII units", strings.Repeat("a", 4096), true},
		{"4097 ASCII units", strings.Repeat("a", 4097), false},
		{"4096 units ending in a non-BMP emoji", strings.Repeat("a", 4094) + "😀", true},
		{"4097 units ending in a non-BMP emoji", strings.Repeat("a", 4095) + "😀", false},
		{"4096 units of an escaped character", strings.Repeat("&lt;", 1024), true},
		{"4097 units of an escaped character", strings.Repeat("&lt;", 1024) + "a", false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testUTF16CodeUnits(testCase.text); got != 4096 && got != 4097 {
				t.Fatalf("fixture is %d units, want 4096 or 4097", got)
			}
			server, captured, mu := newCaptureServer(t, okHandler)
			api, err := NewAPI(server.URL, "secret-token", server.Client())
			if err != nil {
				t.Fatalf("new api: %v", err)
			}
			_, err = api.SendMessageResult(context.Background(), 42, testCase.text)
			mu.Lock()
			requests := len(*captured)
			mu.Unlock()
			if testCase.send {
				if err != nil {
					t.Fatalf("send 4096-unit message: %v", err)
				}
				if requests != 1 {
					t.Fatalf("sent %d requests, want 1", requests)
				}
				mu.Lock()
				body := (*captured)[0].body
				mu.Unlock()
				if body["text"] != testCase.text {
					t.Fatal("the sent text was truncated or rewritten")
				}
				return
			}
			if !errors.Is(err, ErrMessageTooLong) {
				t.Fatalf("error = %v, want ErrMessageTooLong", err)
			}
			if requests != 0 {
				t.Fatalf("rejected text produced %d requests, want 0", requests)
			}
		})
	}
}

// TestSendMessageEnforcesTheSameGuard proves the plain Sender path shares the
// guard through SendMessageResult.
func TestSendMessageEnforcesTheSameGuard(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	err = api.SendMessage(context.Background(), 42, strings.Repeat("a", 4097))
	if !errors.Is(err, ErrMessageTooLong) {
		t.Fatalf("error = %v, want ErrMessageTooLong", err)
	}
	mu.Lock()
	requests := len(*captured)
	mu.Unlock()
	if requests != 0 {
		t.Fatalf("rejected text produced %d requests, want 0", requests)
	}
}

type scriptedReplySender struct {
	texts []string
	errs  []error
}

func (s *scriptedReplySender) SendMessage(_ context.Context, _ identity.ChatID, text string) error {
	index := len(s.texts)
	s.texts = append(s.texts, text)
	if index < len(s.errs) {
		return s.errs[index]
	}
	return nil
}

func newReplyHarness(t *testing.T, sender Sender) (*Router, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	router, err := NewRouter(RouterOptions{
		Sender: sender,
		Profiles: &fakeProfiles{view: ProfileView{
			Configured: true,
			Region:     "mykolaiv",
			Queue:      "1.1",
		}},
		Status: &fakeStatus{},
		Clock:  clock.NewFakeClock(fixedNow),
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatalf("new router: %v", err)
	}
	return router, logs
}

// TestRouterReplySendsOneSafeFallbackForTheTooLongSentinel covers change task
// 4.3: exactly one fixed fallback, no retry, and no log when the fallback
// itself succeeds.
func TestRouterReplySendsOneSafeFallbackForTheTooLongSentinel(t *testing.T) {
	sender := &scriptedReplySender{errs: []error{ErrMessageTooLong, nil}}
	router, logs := newReplyHarness(t, sender)
	oversize := strings.Repeat("a", 5000)

	err := router.reply(context.Background(), 7, "config", "", 42, oversize)
	if err != nil {
		t.Fatalf("reply: %v", err)
	}
	if len(sender.texts) != 2 {
		t.Fatalf("sent %d messages, want the rejected text and one fallback", len(sender.texts))
	}
	if sender.texts[0] != oversize {
		t.Fatal("the rejected text was truncated before the send attempt")
	}
	if sender.texts[1] != messageTooLongFallback {
		t.Fatalf("fallback = %q, want the fixed safe copy", sender.texts[1])
	}
	if testUTF16CodeUnits(messageTooLongFallback) > 4096 {
		t.Fatal("the fallback itself exceeds the outbound limit")
	}
	if strings.Contains(logs.String(), "telegram reply send failed") {
		t.Fatalf("a successful fallback produced an error log:\n%s", logs.String())
	}
}

// TestRouterReplyLogsAndReturnsAFailedFallback covers the same task: the
// fallback is attempted once, and its failure is logged and returned at the
// same owner instead of surfacing a second error class.
func TestRouterReplyLogsAndReturnsAFailedFallback(t *testing.T) {
	fallbackErr := errors.New("fallback transport failed")
	sender := &scriptedReplySender{errs: []error{ErrMessageTooLong, fallbackErr}}
	router, logs := newReplyHarness(t, sender)

	err := router.reply(context.Background(), 7, "config", "", 42, strings.Repeat("a", 5000))
	if !errors.Is(err, fallbackErr) {
		t.Fatalf("error = %v, want the fallback send error", err)
	}
	if len(sender.texts) != 2 {
		t.Fatalf("sent %d messages, want one rejected attempt and one fallback", len(sender.texts))
	}
	if got := strings.Count(logs.String(), "telegram reply send failed"); got != 1 {
		t.Fatalf("logged %d fallback failures, want 1:\n%s", got, logs.String())
	}
	if !strings.Contains(logs.String(), "result=fallback_failed") {
		t.Fatalf("fallback failure log is missing the fallback result:\n%s", logs.String())
	}
}

// TestRouterReplyNeverFallsBackForOtherSendErrors proves the fallback is tied
// to the sentinel only.
func TestRouterReplyNeverFallsBackForOtherSendErrors(t *testing.T) {
	sendErr := errors.New("already delivered maybe")
	sender := &scriptedReplySender{errs: []error{sendErr}}
	router, logs := newReplyHarness(t, sender)

	err := router.reply(context.Background(), 7, "config", "", 42, "hello")
	if !errors.Is(err, sendErr) {
		t.Fatalf("error = %v, want the original send error", err)
	}
	if len(sender.texts) != 1 {
		t.Fatalf("sent %d messages, want no fallback for a non-sentinel error", len(sender.texts))
	}
	if strings.Contains(logs.String(), messageTooLongFallback) {
		t.Fatal("a non-sentinel failure sent or logged the fallback")
	}
	if got := strings.Count(logs.String(), "telegram reply send failed"); got != 1 {
		t.Fatalf("logged %d send failures, want 1:\n%s", got, logs.String())
	}
}

func requireBalancedTags(t *testing.T, text string) {
	t.Helper()
	var stack []string
	for index := 0; index < len(text); {
		if text[index] != '<' {
			index++
			continue
		}
		end := strings.IndexByte(text[index:], '>')
		if end < 0 {
			t.Fatalf("unterminated tag in %q", text)
		}
		tag := text[index+1 : index+end]
		if strings.HasPrefix(tag, "/") {
			name := strings.TrimPrefix(tag, "/")
			if len(stack) == 0 || stack[len(stack)-1] != name {
				t.Fatalf("unbalanced closing tag </%s>:\n%s", name, text)
			}
			stack = stack[:len(stack)-1]
		} else if tag != "" {
			stack = append(stack, tag)
		}
		index += end + 1
	}
	if len(stack) != 0 {
		t.Fatalf("unclosed tags %v:\n%s", stack, text)
	}
}

// TestRegionReportEscapesSourceDerivedValues covers change task 4.4 within the
// Telegram renderer: region, operator, queue, and interval text derived from
// the source or catalogs is HTML-escaped and the static markup stays balanced.
func TestRegionReportEscapesSourceDerivedValues(t *testing.T) {
	summary := RegionSummary{
		Region:     "dnipro",
		RegionName: "Область & <b>назва</b>",
		Label:      "2026-11-21",
		Groups: []OperatorGroup{
			{Operator: "op&1", OperatorName: "Оператор <i>&amp;", Queues: []NowView{
				{
					Queue: "1.1<script>",
					State: model.StateScheduled,
					Next: &IntervalView{
						StartLocal: "10:00<b>",
						EndLocal:   "11:00</b>",
					},
				},
			}},
			{Operator: "op2", OperatorName: "", Queues: []NowView{{Queue: "2.2"}}},
		},
	}
	text := renderRegion(summary)
	requireBalancedTags(t, text)
	for _, raw := range []string{"<script>", "Область & <b>", "Оператор <i>", "10:00<b>", "1.1<script>"} {
		if strings.Contains(text, raw) {
			t.Fatalf("renderRegion did not escape %q:\n%s", raw, text)
		}
	}
	for _, want := range []string{"&amp;", "&lt;b&gt;", "&lt;i&gt;", "&lt;script&gt;", "10:00&lt;b&gt;"} {
		if !strings.Contains(text, want) {
			t.Fatalf("renderRegion is missing the escaped form %q:\n%s", want, text)
		}
	}
	if testUTF16CodeUnits(text) > 4096 {
		t.Fatalf("escaped report is %d UTF-16 units, want at most 4096", testUTF16CodeUnits(text))
	}
}
