package telegram

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestAPIGetUpdatesParsesCallbackQueryUpdates proves the update model accepts
// callback queries alongside the existing message path: a callback update, a
// message update, an update with neither payload, a callback without a
// message, and a callback whose message is inaccessible (date == 0).
func TestAPIGetUpdatesParsesCallbackQueryUpdates(t *testing.T) {
	const payload = `{"ok":true,"result":[
		{"update_id":9,"callback_query":{"id":"cb-1","from":{"id":42,"first_name":"Оксана","is_bot":false},"message":{"message_id":77,"chat":{"id":42,"type":"private"},"date":1700000000},"data":"v1:AbCdEfGhIjKlMnOp"}},
		{"update_id":10,"message":{"message_id":78,"from":{"id":42},"chat":{"id":42,"type":"private"},"date":1700000001,"text":"/now"}},
		{"update_id":11},
		{"update_id":12,"callback_query":{"id":"cb-2","from":{"id":42},"data":"v1:AbCdEfGhIjKlMnOp"}},
		{"update_id":13,"callback_query":{"id":"cb-3","from":{"id":42},"message":{"message_id":79,"chat":{"id":42,"type":"private"},"date":0},"data":"v1:AbCdEfGhIjKlMnOp"}}
	]}`
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(payload))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	updates, err := api.GetUpdates(context.Background(), 7, 100, time.Second)
	if err != nil {
		t.Fatalf("get updates: %v", err)
	}
	if len(updates) != 5 {
		t.Fatalf("updates = %d, want 5", len(updates))
	}

	callback := updates[0]
	if callback.Message != nil || callback.CallbackQuery == nil {
		t.Fatalf("callback update = %+v, want only a callback query", callback)
	}
	if callback.CallbackQuery.ID != "cb-1" ||
		callback.CallbackQuery.From == nil || callback.CallbackQuery.From.ID != 42 ||
		callback.CallbackQuery.Data != "v1:AbCdEfGhIjKlMnOp" {
		t.Fatalf("callback query = %+v", callback.CallbackQuery)
	}
	message, ok := callback.CallbackQuery.AccessibleMessage()
	if !ok || message.MessageID != 77 || message.Chat.ID != 42 || message.Date != 1700000000 {
		t.Fatalf("accessible message = %+v, %v", message, ok)
	}

	if updates[1].CallbackQuery != nil || updates[1].Message == nil || updates[1].Message.Text != "/now" {
		t.Fatalf("message update = %+v, want the unchanged message path", updates[1])
	}

	if updates[2].CallbackQuery != nil || updates[2].Message != nil {
		t.Fatalf("empty update = %+v, want neither payload", updates[2])
	}

	if updates[3].CallbackQuery == nil {
		t.Fatalf("update = %+v, want a callback query without a message", updates[3])
	}
	if _, accessible := updates[3].CallbackQuery.AccessibleMessage(); accessible {
		t.Fatal("a callback without a message must not be accessible")
	}

	if updates[4].CallbackQuery == nil || updates[4].CallbackQuery.Message == nil {
		t.Fatalf("update = %+v, want an inaccessible message parsed", updates[4])
	}
	if _, accessible := updates[4].CallbackQuery.AccessibleMessage(); accessible {
		t.Fatal("a callback message with date == 0 must be inaccessible")
	}

	mu.Lock()
	defer mu.Unlock()
	allowed, _ := (*captured)[0].body["allowed_updates"].([]any)
	seen := map[string]bool{}
	for _, value := range allowed {
		seen[value.(string)] = true
	}
	if !seen["message"] || !seen["callback_query"] {
		t.Fatalf("allowed_updates = %v, want message and callback_query", allowed)
	}
}

func TestNewCallbackDataUsesTheSingleHandleEnvelope(t *testing.T) {
	seen := make(map[string]struct{}, 32)
	for range 32 {
		data, err := NewCallbackData()
		if err != nil {
			t.Fatalf("new callback data: %v", err)
		}
		if len(data) != 19 {
			t.Fatalf("callback data %q has %d bytes, want 19", data, len(data))
		}
		if !strings.HasPrefix(data, "v1:") {
			t.Fatalf("callback data %q lacks the v1 envelope", data)
		}
		for i := range len(data) {
			if data[i] < 0x20 || data[i] > 0x7e {
				t.Fatalf("callback data %q is not ASCII", data)
			}
		}
		handle, err := ParseCallbackData(data)
		if err != nil {
			t.Fatalf("parse callback data %q: %v", data, err)
		}
		if len(handle) != 16 {
			t.Fatalf("handle %q has %d characters, want 16", handle, len(handle))
		}
		if strings.ContainsAny(handle, ":/|,. ") {
			t.Fatalf("handle %q carries an action, target, or identity separator", handle)
		}
		seen[data] = struct{}{}
	}
	if len(seen) != 32 {
		t.Fatalf("generated %d unique payloads, want 32", len(seen))
	}
}

func TestInlineKeyboardButtonRejectsInvalidCallbackData(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{name: "empty", data: ""},
		{name: "prefix only", data: "v1:"},
		{name: "oversized", data: "v1:" + strings.Repeat("A", 64)},
		{name: "non ascii at envelope length", data: "v1:" + strings.Repeat("Ж", 8) + "A"},
		{name: "wrong envelope", data: "v2:AbCdEfGhIjKlMnOp"},
		{name: "action payload", data: "set_region:kyiv"},
		{name: "action and target payload", data: "v1:handle:set_region:kyiv"},
		{name: "short handle", data: "v1:abc"},
		{name: "padded handle", data: "v1:AbCdEfGhIjKlMn=="},
		{name: "standard base64 alphabet", data: "v1:AbCdEfGhIjKlMnO+"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			button, err := NewInlineKeyboardButton("Київ", tc.data)
			if err == nil {
				t.Fatalf("button %+v accepted invalid callback data %q", button, tc.data)
			}
			if !errors.Is(err, ErrInvalidCallbackData) {
				t.Fatalf("error = %v, want ErrInvalidCallbackData", err)
			}
		})
	}

	data, err := NewCallbackData()
	if err != nil {
		t.Fatalf("new callback data: %v", err)
	}
	button, err := NewInlineKeyboardButton("Київ", data)
	if err != nil {
		t.Fatalf("valid button: %v", err)
	}
	if button.Text != "Київ" || button.CallbackData != data {
		t.Fatalf("button = %+v, want the label and handle intact", button)
	}
}

func TestAPISendMessageResultReturnsCreatedMessage(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":314,"chat":{"id":42,"type":"private"},"date":1700000000,"text":"Готово"}}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	sent, err := api.SendMessageResult(context.Background(), 42, "<b>Готово</b>")
	if err != nil {
		t.Fatalf("send message result: %v", err)
	}
	if sent.MessageID != 314 || sent.Chat.ID != 42 || sent.Chat.Type != "private" {
		t.Fatalf("sent message = %+v, want the created id and chat", sent)
	}
	mu.Lock()
	defer mu.Unlock()
	body := (*captured)[0].body
	if body["text"] != "<b>Готово</b>" {
		t.Fatalf("text = %v, want the visible reply text unchanged", body["text"])
	}
	if body["parse_mode"] != "HTML" || body["disable_web_page_preview"] != true {
		t.Fatalf("body = %v, want the existing send shape", body)
	}
	if _, ok := body["reply_markup"]; ok {
		t.Fatalf("body = %v, want no keyboard on the initial send", body)
	}
}

func TestAPICallbackAndEditCallsSendBoundedBodies(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":77,"chat":{"id":42,"type":"private"}}}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	data, err := NewCallbackData()
	if err != nil {
		t.Fatalf("new callback data: %v", err)
	}
	button, err := NewInlineKeyboardButton("Київ", data)
	if err != nil {
		t.Fatalf("new button: %v", err)
	}
	markup := InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{button}}}

	if err := api.AnswerCallbackQuery(context.Background(), "cb-1", "Готово"); err != nil {
		t.Fatalf("answer callback query: %v", err)
	}
	if err := api.EditMessageText(context.Background(), 42, 77, "<b>Оновлено</b>", &markup); err != nil {
		t.Fatalf("edit message text: %v", err)
	}
	if err := api.EditMessageReplyMarkup(context.Background(), 42, 77, &markup); err != nil {
		t.Fatalf("edit message markup: %v", err)
	}
	if err := api.EditMessageReplyMarkup(context.Background(), 42, 77, nil); err != nil {
		t.Fatalf("remove message markup: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	requests := *captured
	if len(requests) != 4 {
		t.Fatalf("requests = %d, want 4", len(requests))
	}
	if !strings.HasSuffix(requests[0].path, "/answerCallbackQuery") {
		t.Fatalf("path = %q, want answerCallbackQuery", requests[0].path)
	}
	if requests[0].body["callback_query_id"] != "cb-1" || requests[0].body["text"] != "Готово" {
		t.Fatalf("answer body = %v", requests[0].body)
	}

	editText := requests[1]
	if !strings.HasSuffix(editText.path, "/editMessageText") {
		t.Fatalf("path = %q, want editMessageText", editText.path)
	}
	if editText.body["chat_id"] != float64(42) || editText.body["message_id"] != float64(77) {
		t.Fatalf("edit text target = %v", editText.body)
	}
	if editText.body["text"] != "<b>Оновлено</b>" || editText.body["parse_mode"] != "HTML" || editText.body["disable_web_page_preview"] != true {
		t.Fatalf("edit text body = %v", editText.body)
	}
	if got := nestedCallbackData(t, editText.body["reply_markup"]); got != data {
		t.Fatalf("callback_data = %q, want %q", got, data)
	}

	editMarkup := requests[2]
	if !strings.HasSuffix(editMarkup.path, "/editMessageReplyMarkup") {
		t.Fatalf("path = %q, want editMessageReplyMarkup", editMarkup.path)
	}
	if got := nestedCallbackData(t, editMarkup.body["reply_markup"]); got != data {
		t.Fatalf("callback_data = %q, want %q", got, data)
	}

	removal := requests[3]
	keyboard, ok := removal.body["reply_markup"].(map[string]any)["inline_keyboard"].([]any)
	if !ok || len(keyboard) != 0 {
		t.Fatalf("removal reply_markup = %v, want an empty inline keyboard", removal.body["reply_markup"])
	}
}

func nestedCallbackData(t *testing.T, raw any) string {
	t.Helper()
	markup, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("reply_markup = %v, want an object", raw)
	}
	rows, ok := markup["inline_keyboard"].([]any)
	if !ok || len(rows) != 1 {
		t.Fatalf("inline_keyboard = %v, want one row", markup["inline_keyboard"])
	}
	row, ok := rows[0].([]any)
	if !ok || len(row) != 1 {
		t.Fatalf("row = %v, want one button", rows[0])
	}
	button, ok := row[0].(map[string]any)
	if !ok {
		t.Fatalf("button = %v, want an object", row[0])
	}
	data, _ := button["callback_data"].(string)
	return data
}

func TestAPICallbackAndEditCallsRejectUnboundedBodies(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}

	if err := api.AnswerCallbackQuery(context.Background(), "", ""); err == nil {
		t.Fatal("expected an empty callback query id to be rejected")
	}
	if err := api.AnswerCallbackQuery(context.Background(), "cb-1", strings.Repeat("я", 201)); err == nil {
		t.Fatal("expected an oversized callback answer to be rejected")
	}
	if err := api.EditMessageText(context.Background(), 42, 77, "", nil); err == nil {
		t.Fatal("expected an empty edit text to be rejected")
	}
	if err := api.EditMessageText(context.Background(), 42, 77, strings.Repeat("я", 4097), nil); err == nil {
		t.Fatal("expected an oversized edit text to be rejected")
	}
	if err := api.EditMessageReplyMarkup(context.Background(), 0, 77, nil); err == nil {
		t.Fatal("expected a missing chat id to be rejected")
	}
	invalid := InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{{
		Text:         "Київ",
		CallbackData: "set_region:kyiv",
	}}}}
	if err := api.EditMessageText(context.Background(), 42, 77, "text", &invalid); err == nil {
		t.Fatal("expected invalid callback data to be rejected")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*captured) != 0 {
		t.Fatalf("requests = %d, want no request for a rejected body", len(*captured))
	}
}

func TestEditFailureClassificationByStatus(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		payload string
		want    EditFailure
	}{
		{
			name:    "not modified description is unconfirmed",
			status:  http.StatusBadRequest,
			payload: `{"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}`,
			want:    EditFailureUnconfirmed,
		},
		{
			name:    "forbidden",
			status:  http.StatusForbidden,
			payload: `{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`,
			want:    EditFailureForbidden,
		},
		{
			name:    "rate limited",
			status:  http.StatusTooManyRequests,
			payload: `{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":3}}`,
			want:    EditFailureRateLimited,
		},
		{
			name:    "server failure",
			status:  http.StatusBadGateway,
			payload: `{"ok":false,"error_code":502,"description":"Bad Gateway"}`,
			want:    EditFailureServer,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.payload))
			})
			api, err := NewAPI(server.URL, "secret-token", server.Client())
			if err != nil {
				t.Fatalf("new api: %v", err)
			}
			err = api.EditMessageText(context.Background(), 42, 77, "text", nil)
			if err == nil {
				t.Fatal("expected an edit failure")
			}
			if got := ClassifyEdit(err); got != tc.want {
				t.Fatalf("class = %q, want %q (error %v)", got, tc.want, err)
			}
		})
	}
}

func TestEditFailureClassificationTransportTimeout(t *testing.T) {
	server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
	})
	api, err := NewAPI(server.URL, "secret-token", &http.Client{Timeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	err = api.EditMessageText(context.Background(), 42, 77, "text", nil)
	if err == nil {
		t.Fatal("expected a transport timeout")
	}
	if got := ClassifyEdit(err); got != EditFailureTransport {
		t.Fatalf("class = %q, want %q (error %v)", got, EditFailureTransport, err)
	}
	if got := ClassifyEdit(nil); got != EditFailureNone {
		t.Fatalf("nil class = %q, want %q", got, EditFailureNone)
	}
}

func TestAPIEditMessageTextSerializesEmptyKeyboardForClose(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":77,"chat":{"id":42,"type":"private"}}}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	empty := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{}}
	if err := api.EditMessageText(context.Background(), 42, 77, "closed", empty); err != nil {
		t.Fatalf("edit closed message: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(*captured) != 1 {
		t.Fatalf("requests = %d, want 1", len(*captured))
	}
	markup, ok := (*captured)[0].body["reply_markup"].(map[string]any)
	if !ok {
		t.Fatalf("reply_markup = %v, want an object", (*captured)[0].body["reply_markup"])
	}
	keyboard, ok := markup["inline_keyboard"].([]any)
	if !ok || len(keyboard) != 0 {
		t.Fatalf("inline_keyboard = %v, want an explicit empty array", markup["inline_keyboard"])
	}
}
