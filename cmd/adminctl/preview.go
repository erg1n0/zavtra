package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf16"

	"energy-mk/internal/alert"
	"energy-mk/internal/app"
	"energy-mk/internal/config"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// previewLabel marks every sent test part so no test message can be mistaken
// for a real notification.
const previewLabel = "🧪 ТЕСТОВЕ ПОВІДОМЛЕННЯ (не сповіщення)"

// previewMessageBound is the Telegram Bot API outbound message limit counted
// in escaped-HTML UTF-16 units; it matches telegram's own outbound bound.
const previewMessageBound = 4096

// previewAPIEnv overrides the Bot API base URL. It is a non-secret test seam:
// it only redirects where requests go, never authenticates them.
const previewAPIEnv = "ENERGYMK_TELEGRAM_API_BASE_URL"

// envTelegramBotToken is the only place the send path reads its token from.
const envTelegramBotToken = "ENERGYMK_TELEGRAM_BOT_TOKEN"

// previewConfig is the validated operator preview configuration. It carries
// only non-secret values: the token never comes from the file or argv, only
// from the environment, and only when -send was given.
type previewConfig struct {
	DBPath   string
	Region   string
	Operator string
	Queue    string
	Message  string
	ChatID   int64
}

// previewConfigFile mirrors the JSON file shape. chat_id stays a pointer so a
// print-only preview may omit it while -send can require it explicitly.
type previewConfigFile struct {
	DBPath   string `json:"db_path"`
	Region   string `json:"region"`
	Operator string `json:"operator"`
	Queue    string `json:"queue"`
	Message  string `json:"message"`
	ChatID   *int64 `json:"chat_id"`
}

// parsePreviewConfig strictly validates the preview JSON before any database
// read or network call: unknown fields, missing fields, token-bearing fields,
// an unknown message kind, and a missing send-time chat id are all rejected
// here, so an invalid config can never touch the store or the Bot API.
func parsePreviewConfig(configPath string, send bool) (previewConfig, error) {
	raw, err := os.ReadFile(configPath)
	if err != nil {
		return previewConfig{}, fmt.Errorf("read preview config: %w", err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err == nil {
		for key := range keys {
			if strings.Contains(strings.ToLower(key), "token") {
				return previewConfig{}, fmt.Errorf("preview config field %q must not carry a token: the token comes only from %s", key, envTelegramBotToken)
			}
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var file previewConfigFile
	if err := decoder.Decode(&file); err != nil {
		return previewConfig{}, fmt.Errorf("preview config: %w", err)
	}
	if decoder.More() {
		return previewConfig{}, errors.New("preview config: unexpected data after the JSON object")
	}
	cfg := previewConfig{
		DBPath:   file.DBPath,
		Region:   file.Region,
		Operator: file.Operator,
		Queue:    file.Queue,
		Message:  file.Message,
	}
	for name, value := range map[string]string{
		"db_path":  cfg.DBPath,
		"region":   cfg.Region,
		"operator": cfg.Operator,
		"queue":    cfg.Queue,
		"message":  cfg.Message,
	} {
		if strings.TrimSpace(value) == "" {
			return previewConfig{}, fmt.Errorf("preview config requires a non-empty %q", name)
		}
	}
	if !app.PreviewMessage(cfg.Message).Valid() {
		return previewConfig{}, fmt.Errorf("preview config message %q is not one of now, day, tomorrow, digest, tomorrow_publication", cfg.Message)
	}
	if file.ChatID != nil {
		cfg.ChatID = *file.ChatID
	}
	if send && cfg.ChatID == 0 {
		return previewConfig{}, errors.New("preview config requires a non-zero chat_id with -send")
	}
	if !filepath.IsAbs(cfg.DBPath) {
		absoluteConfig, err := filepath.Abs(configPath)
		if err != nil {
			return previewConfig{}, fmt.Errorf("resolve preview config path: %w", err)
		}
		cfg.DBPath = filepath.Join(filepath.Dir(absoluteConfig), cfg.DBPath)
	}
	return cfg, nil
}

// runPreview renders one scope's production message from a read-only database
// and optionally sends it as labelled test parts. Without -send it performs no
// network call and needs no token; with -send it makes exactly one send
// attempt per part, never retries, and stops at the first rejected or
// ambiguous part without sending later parts.
func runPreview(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer, deps Dependencies) int {
	flags := flag.NewFlagSet("preview", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "operator preview JSON config file")
	send := flags.Bool("send", false, "send the rendered parts as labelled test messages")
	if err := flags.Parse(args); err != nil {
		fmt.Fprintln(stderr, "adminctl: invalid preview arguments")
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(stderr, "adminctl: preview requires -config")
		return 2
	}
	now := time.Now
	if deps.Now != nil {
		now = deps.Now
	}
	cfg, err := parsePreviewConfig(*configPath, *send)
	if err != nil {
		fmt.Fprintln(stderr, "adminctl: invalid preview configuration")
		return 2
	}
	var token string
	if *send {
		token = strings.TrimSpace(getenv(envTelegramBotToken))
		if token == "" {
			fmt.Fprintf(stderr, "adminctl: preview -send requires %s in the environment\n", envTelegramBotToken)
			return 2
		}
	}
	freshness, err := config.LoadFreshnessFrom(func(key string) (string, bool) {
		value := getenv(key)
		return value, value != ""
	})
	if err != nil {
		fmt.Fprintln(stderr, "adminctl: invalid freshness configuration")
		return 2
	}

	ro, err := store.OpenReadOnly(ctx, cfg.DBPath)
	if err != nil {
		fmt.Fprintln(stderr, "adminctl: cannot open read-only database")
		return 1
	}
	defer closeDatabase(ro, deps, stderr, "read-only database")
	if err := ro.Check(ctx); err != nil {
		fmt.Fprintln(stderr, "adminctl: read-only database check failed")
		return 1
	}
	req := app.PreviewRequest{
		Region:     model.RegionID(cfg.Region),
		Operator:   model.OperatorID(cfg.Operator),
		Queue:      model.QueueKey(cfg.Queue),
		Message:    app.PreviewMessage(cfg.Message),
		Now:        now(),
		Thresholds: ranok.Thresholds{FetchRecency: freshness.FetchRecency, MaxPublicationAge: freshness.MaxPublicationAge},
	}
	data, err := app.LoadPreviewData(ctx, ro.Conn, req)
	if err != nil {
		// Only the bounded rejection reason reaches the operator. The raw
		// error may carry store detail, scope identifiers or dates, so an
		// unclassified failure keeps a fixed generic description.
		reason := "the preview data could not be read"
		var rejection *app.PreviewRejection
		if errors.As(err, &rejection) {
			reason = rejection.Reason()
		}
		fmt.Fprintf(stderr, "adminctl: load preview data: %s\n", reason)
		return 1
	}
	if err := ro.Check(ctx); err != nil {
		fmt.Fprintln(stderr, "adminctl: read-only database check failed")
		return 1
	}
	label := ""
	if *send {
		label = previewLabel
	}
	// Every labelled part is built and bounded before the first network call:
	// the timeline and day kinds reserve the label inside their splitting
	// seams, and a part that cannot stay within the bound fails closed and
	// sends nothing.
	parts, err := renderPreview(data, cfg.Message, label)
	if err != nil {
		fmt.Fprintln(stderr, "adminctl: render preview failed")
		return 1
	}

	if !*send {
		printParts(stdout, parts)
		return 0
	}

	for index, part := range parts {
		if units := utf16Units(part); units > previewMessageBound {
			fmt.Fprintf(stderr, "adminctl: labelled part %d/%d carries %d units over the %d-unit bound; nothing was sent\n", index+1, len(parts), units, previewMessageBound)
			return 1
		}
	}
	api, err := telegram.NewAPI(baseURL(deps, getenv), token, deps.HTTPClient, telegram.WithLogger(deps.Logger))
	if err != nil {
		fmt.Fprintln(stderr, "adminctl: invalid telegram api configuration")
		return 1
	}
	chatID := identity.ChatID(cfg.ChatID)
	for index, part := range parts {
		if _, err := api.SendMessageResult(ctx, chatID, part); err != nil {
			fmt.Fprintf(stderr, "adminctl: send stopped at part %d/%d: %s\n", index+1, len(parts), previewSendFailure(err))
			fmt.Fprintf(stderr, "adminctl: sent prefix: %d part(s); unsent tail: %d part(s)\n", index, len(parts)-index-1)
			return 1
		}
	}
	fmt.Fprintf(stderr, "adminctl: sent %d labelled test part(s)\n", len(parts))
	return 0
}

// previewSendFailure never exposes error text supplied by a transport or API.
func previewSendFailure(err error) string {
	var apiErr *telegram.APIError
	if errors.As(err, &apiErr) {
		return "rejected by the Bot API"
	}
	return "uncertain outcome (the API may or may not have received it)"
}

// baseURL resolves the Bot API base URL: the injected seam first, then the
// non-secret test env override, then telegram's production default.
func baseURL(deps Dependencies, getenv func(string) string) string {
	if deps.APIBaseURL != "" {
		return deps.APIBaseURL
	}
	if value := getenv(previewAPIEnv); value != "" {
		return value
	}
	return ""
}

// renderPreview renders the configured kind through the production renderers
// the bot itself uses; it never copies a renderer or a trust gate and never
// adds the live command's named-profile envelope. An empty label renders the
// exact production shape. The send label routes the timeline kinds (digest,
// tomorrow_publication) through the labelled renderers and the day kinds
// (day, tomorrow) through the labelled day splitters, whose seams reserve the
// label's UTF-16 units before any boundary is chosen and re-split only at
// whole-row boundaries. The single-part /now reply carries the label as a
// prefix; the caller's bound check fails that send closed when the one part
// cannot carry it, because /now has no rows to re-split.
func renderPreview(data app.PreviewData, message string, label string) ([]string, error) {
	switch app.PreviewMessage(message) {
	case app.PreviewNow:
		view, err := app.BuildNowView(data)
		if err != nil {
			return nil, err
		}
		return prefixLabel([]string{telegram.RenderNow(view)}, label), nil
	case app.PreviewDay:
		view, err := app.BuildDayView(data, false)
		if err != nil {
			return nil, err
		}
		if label != "" {
			return telegram.RenderTodayMessagesLabelled(view, label)
		}
		return telegram.RenderTodayMessages(view), nil
	case app.PreviewTomorrow:
		view, err := app.BuildDayView(data, true)
		if err != nil {
			return nil, err
		}
		if label != "" {
			return telegram.RenderTomorrowMessagesLabelled(view, label)
		}
		return telegram.RenderTomorrowMessages(view), nil
	case app.PreviewDigest:
		if data.DigestPrimary == nil {
			return nil, errors.New("adminctl: digest preview has no authoritative primary snapshot")
		}
		today := *data.DigestPrimary
		profile := alertProfile(data, today)
		if label != "" {
			return alert.RenderDigestLabelled(profile, today, data.DigestPrevious, data.Now, label)
		}
		return alert.RenderDigest(profile, today, data.DigestPrevious, data.Now)
	case app.PreviewTomorrowPublication:
		return renderTomorrowPublication(data, label)
	default:
		return nil, fmt.Errorf("preview message kind %q is not one of now, day, tomorrow, digest, tomorrow_publication", message)
	}
}

// daySnapshot selects the latest snapshot for the kind's primary Kyiv date.
func daySnapshot(data app.PreviewData, tomorrow bool) (model.Snapshot, error) {
	day, err := app.BuildStatusDayView(data, tomorrow)
	if err != nil {
		return model.Snapshot{}, err
	}
	var chosen model.Snapshot
	found := false
	for _, snapshot := range data.Snapshots {
		if snapshot.DateLabel != day.Label {
			continue
		}
		if !found || snapshot.Provenance.FetchedAt.After(chosen.Provenance.FetchedAt) {
			chosen, found = snapshot, true
		}
	}
	if !found {
		return model.Snapshot{}, fmt.Errorf("no %s snapshot for queue %s", day.Label, data.Scope.Queue)
	}
	return chosen, nil
}

// alertProfile builds the renderer-scoped profile the alert renderers accept.
// It carries only publishable rendering inputs, never credentials.
func alertProfile(data app.PreviewData, snapshot model.Snapshot) alert.Profile {
	return alert.Profile{
		Region:      data.Scope.Region,
		RegionLabel: data.RegionName,
		Operator:    data.Scope.Operator,
		Queue:       data.Scope.Queue,
		Source:      snapshot.Source,
	}
}

// renderTomorrowPublication wires the tomorrow-publication preview to
// alert.RenderTomorrowPublication (align-schedule-messages task 5.1): the
// shared day-timeline presentation renders tomorrow's full day, the alert
// keeps the publication headline, the region/queue line, and the
// publication-time footer, and an oversized timeline is split by the shared
// Timeline.SplitTimeline seam. A nil Kyiv location lets the renderer load its
// own calendar.
func renderTomorrowPublication(data app.PreviewData, label string) ([]string, error) {
	day, err := app.BuildStatusDayView(data, true)
	if err != nil {
		return nil, err
	}
	snapshot, err := daySnapshot(data, true)
	if err != nil {
		return nil, err
	}
	profile := alertProfile(data, snapshot)
	if label != "" {
		return alert.RenderTomorrowPublicationLabelled(profile, day, nil, label)
	}
	return alert.RenderTomorrowPublication(profile, day, nil)
}

// printParts writes the parts in order, separated by marker lines that are
// framing only and never part of any message text.
func printParts(stdout io.Writer, parts []string) {
	for index, part := range parts {
		if index > 0 {
			fmt.Fprintf(stdout, "--- part %d/%d ---\n", index+1, len(parts))
		}
		fmt.Fprintln(stdout, part)
	}
}

// utf16Units counts the units Telegram charges for text.
func utf16Units(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// prefixLabel carries the visible test label onto the single-part /now reply,
// whose production form is one message with no rows to re-split. A part that
// cannot carry the label fails the whole send closed through the caller's
// bound check; the day kinds reserve the label before splitting instead.
func prefixLabel(parts []string, label string) []string {
	if label == "" {
		return parts
	}
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, label+"\n\n"+part)
	}
	return out
}
