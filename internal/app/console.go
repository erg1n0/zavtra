package app

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"energy-mk/internal/admin"
	"energy-mk/internal/announcement"
	"energy-mk/internal/apperr"
	"energy-mk/internal/auth"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// Retention settings keys written by the console and read by retention jobs.
const (
	settingDeliveryDays  = "retention_delivery_days"
	settingAggregateDays = "retention_aggregate_days"
	settingMinGroup      = "retention_min_group"
)

// ConsoleDeps are the composition inputs for the administration console.
type ConsoleDeps struct {
	DispatchLock sync.Locker
	Config       config.Config
	DB           *sql.DB
	Clock        clock.Clock
	HTTPClient   *http.Client
	// Logger receives sanitized operational diagnostics. The login handler
	// records only fixed failure classes, never identities or credentials.
	Logger *slog.Logger
	// Refresh and RefreshAudit enable the privileged immediate-refresh action.
	// The console exposes it only when both are set.
	Refresh      admin.RefreshService
	RefreshAudit admin.RefreshAudit
	// SvitloAuthority enforces the current deployment manifest before any
	// reserved fallback diagnostics are read. Nil builds the configured
	// authority from Config.SvitloFallbackManifest.
	SvitloAuthority *SvitloAuthority
}

type consoleFallbackGate struct {
	authority *SvitloAuthority
}

func (g *consoleFallbackGate) CurrentReservedGeneration(ctx context.Context) (int64, bool, error) {
	if g == nil || g.authority == nil {
		return 0, false, nil
	}
	state, err := g.authority.Enforce(ctx)
	if err != nil {
		return 0, false, err
	}
	return state.Generation, state.Active, nil
}

// NewConsole builds the authenticated administration console handler.
func NewConsole(ctx context.Context, d ConsoleDeps) (http.Handler, error) {
	if d.DB == nil {
		return nil, fmt.Errorf("app: console requires a database")
	}
	now := d.Clock
	if now == nil {
		now = clock.SystemClock{}
	}
	httpClient := d.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	logger := d.Logger
	if logger == nil {
		logger = slog.Default()
	}
	svitloAuthority := d.SvitloAuthority
	if svitloAuthority == nil {
		configured, err := NewConfiguredSvitloAuthority(d.DB, d.Config.SvitloFallbackManifest, now.Now)
		if err != nil {
			return nil, fmt.Errorf("app: build console svitlo authority: %w", err)
		}
		svitloAuthority = configured
	}

	authService, err := auth.New(auth.Config{
		DB:                d.DB,
		Clock:             now,
		SessionKey:        []byte(d.Config.SessionKey),
		TOTPEncryptionKey: []byte(d.Config.TOTPEncryptionKey),
		Logger:            logger,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build auth service: %w", err)
	}

	transport, err := auth.NewTransport(auth.TransportConfig{
		Mode:              auth.TransportMode(d.Config.AdminTransport),
		TrustedProxyCIDRs: splitCIDRs(d.Config.TrustedProxyCIDR),
	})
	if err != nil {
		return nil, fmt.Errorf("app: build console transport: %w", err)
	}

	api, err := telegram.NewAPI("", d.Config.TelegramBotToken, httpClient, telegram.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("app: build telegram api: %w", err)
	}

	repo := &announcementRepository{db: d.DB, clock: now}
	directory := &announcementDirectory{db: d.DB}
	fanout, err := delivery.NewFanout(d.DB, delivery.FanoutOptions{
		Clock:      now,
		Recipients: &deliveryRecipients{db: d.DB, clock: now},
		Logger:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		return nil, fmt.Errorf("app: build announcement fanout: %w", err)
	}
	announcementService, err := announcement.New(announcement.Options{
		Clock:      now,
		Repository: repo,
		Directory:  directory,
		Dispatcher: &announcementDispatcher{db: d.DB, fanout: fanout, renderer: announcement.HTMLRenderer{}},
		Audit:      &announcementAudit{db: d.DB},
	})
	if err != nil {
		return nil, fmt.Errorf("app: build announcement service: %w", err)
	}

	privacyService, err := privacy.New(d.DB, privacy.Options{
		DispatchLock: d.DispatchLock,
		Clock:        now,
		Confirmation: &confirmationSender{api: api},
		Logger:       logger,
		EmitDecision: func(ctx context.Context, db *sql.DB, changes []store.TerminalChange, kind string) {
			emitDeliveryDecisions(ctx, logger, db, changes, kind)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("app: build privacy service: %w", err)
	}

	console, err := admin.New(admin.Options{
		Auth:          &consoleAuth{auth: authService},
		Health:        &consoleHealth{db: d.DB},
		Announcements: &consoleAnnouncements{service: announcementService, db: d.DB},
		Support: &consoleSupport{
			db:      d.DB,
			privacy: privacyService,
			photo:   &telegramPhoto{token: d.Config.TelegramBotToken, client: httpClient},
		},
		Deletions:    &consoleDeletions{db: d.DB, privacy: privacyService},
		Retention:    &consoleRetention{db: d.DB, clock: now, defaults: retentionDefaults(d.Config)},
		Analytics:    &consoleAnalytics{db: d.DB, clock: now, defaults: retentionDefaults(d.Config)},
		Audit:        &consoleAudit{db: d.DB},
		Policy:       &consolePolicy{db: d.DB},
		FallbackDB:   d.DB,
		FallbackGate: &consoleFallbackGate{authority: svitloAuthority},
		Refresh:      d.Refresh,
		RefreshAudit: d.RefreshAudit,
		Clock:        now,
		Logger:       logger,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build admin console: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/admin/", http.StatusSeeOther)
	})
	mux.Handle("GET "+admin.LoginPath, loginPage(authService, now))
	mux.Handle("POST "+admin.LoginPath, loginSubmit(authService, now, logger))
	mux.Handle("POST /admin/logout", requireSession(authService, logoutSubmit(authService)))
	mux.Handle("/admin/", console)
	return transport.Middleware(mux), nil
}

func splitCIDRs(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// --- authentication ----------------------------------------------------------

// consoleAuth adapts auth.Service to admin.Authenticator.
type consoleAuth struct{ auth *auth.Service }

func (c *consoleAuth) Authenticate(ctx context.Context, r *http.Request) (admin.Session, error) {
	session, err := c.auth.ValidateSession(ctx, auth.SessionCookie(r))
	if err != nil {
		return admin.Session{}, err
	}
	return admin.Session{
		AdminUserID: session.AdminUserID,
		Username:    session.Username,
		CSRFToken:   session.CSRFToken,
	}, nil
}

func (c *consoleAuth) VerifyCSRF(session admin.Session, presented string) error {
	return c.auth.VerifyCSRF(auth.Session{CSRFToken: session.CSRFToken}, presented)
}

func requireSession(service *auth.Service, next http.Handler) http.Handler {
	return service.RequireSession(next)
}

var loginTemplate = template.Must(template.New("login").Parse(`<!doctype html>
<html lang="uk"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{{if .Enrolled}}Коди відновлення{{else}}Вхід до консолі{{end}}</title><style>
:root{color-scheme:light dark;--fg:#1d2433;--bg:#f7f8fa;--card:#fff;--line:#d5dae3;--muted:#5b6475;--accent:#2457c5;--on-accent:#fff;--bad:#a3232a}
@media(prefers-color-scheme:dark){
  :root{--fg:#f1f4fa;--bg:#121722;--card:#1d2433;--line:#39455c;--muted:#b3bed1;--accent:#9abaff;--on-accent:#101b34;--bad:#ffa6ab}
}
*{box-sizing:border-box}
body{margin:0;padding:clamp(1rem,8vh,5rem) 1rem;background:var(--bg);color:var(--fg);font:1rem/1.45 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:28rem;margin:auto;padding:clamp(1rem,5vw,2rem);background:var(--card);border:1px solid var(--line);border-radius:.75rem;overflow-wrap:anywhere}
h1{font-size:1.5rem;line-height:1.25;margin:0 0 .5rem}
a{color:var(--accent);text-underline-offset:.2em}
label{display:block;margin:1rem 0 .3rem;font-weight:600}
input,button{display:block;width:100%;padding:.65rem .75rem;border:1px solid var(--muted);border-radius:.5rem;font:inherit;color:var(--fg);background:var(--bg);-webkit-text-fill-color:currentColor}
input{caret-color:var(--fg)}
input:is(:autofill,:-webkit-autofill){-webkit-text-fill-color:var(--fg);box-shadow:inset 0 0 0 100em var(--bg)}
#totp{font-variant-numeric:tabular-nums;letter-spacing:.2em}
button{margin-top:1.25rem;font-weight:700;color:var(--on-accent);background:var(--accent);border-color:var(--accent);cursor:pointer}
:focus-visible{outline:3px solid var(--accent);outline-offset:3px}
.help{margin:.35rem 0 0;font-size:.9rem;color:var(--muted)}
.error{color:var(--bad);border:1px solid currentColor;border-radius:.5rem;padding:.65rem .75rem}
ul{padding:1rem 1rem 1rem 2rem;background:var(--bg);border-radius:.5rem}
li+li{margin-top:.4rem}
@media(forced-colors:active){
  input,button,input:is(:autofill,:-webkit-autofill){-webkit-text-fill-color:currentColor;caret-color:auto;box-shadow:none}
  :focus-visible{outline-color:Highlight}
}
</style></head><body><main>
{{if .Enrolled}}
<h1>Коди відновлення</h1>
<p>Збережіть одноразові коди відновлення в безпечному місці. Ви бачите їх лише раз.</p>
<ul>{{range .RecoveryCodes}}<li><code>{{.}}</code></li>{{end}}</ul>
<a href="/admin/">Перейти до консолі</a>
{{else}}
<h1>Вхід до консолі</h1>
{{if .Error}}<p class="error" role="alert">{{.Error}}</p>{{end}}
{{if .RecoveryMode}}<a href="{{.Action}}">Використати код автентифікатора</a>
{{else}}<a href="{{.Action}}?method=recovery">Використати код відновлення</a>{{end}}
<form method="post" action="{{.Action}}{{if .RecoveryMode}}?method=recovery{{end}}">
<label for="username">Ім'я адміністратора</label>
<input id="username" name="username" type="text" autocomplete="username" autocapitalize="none" spellcheck="false" required>
<label for="password">Пароль</label>
<input id="password" name="password" type="password" autocomplete="current-password" required>
{{if .RecoveryMode}}
<label for="recovery">Код відновлення</label>
<input id="recovery" name="recovery" type="text" autocomplete="off" autocapitalize="none" spellcheck="false" pattern=".*\S.*" aria-describedby="code-help" required>
<p class="help" id="code-help">Введіть один із невикористаних кодів відновлення.</p>
{{else}}
<label for="totp">Код автентифікатора</label>
<input id="totp" name="totp" type="text" inputmode="numeric" autocomplete="one-time-code" pattern="[0-9]{6}" aria-describedby="code-help" required>
<p class="help" id="code-help">Введіть 6 цифр із застосунку автентифікації без пробілів.</p>
{{end}}
<button type="submit">Увійти</button>
</form>
{{end}}
</main></body></html>`))

type loginView struct {
	Action        string
	RecoveryMode  bool
	Error         string
	Enrolled      bool
	RecoveryCodes []string
}

// loginRecoveryMode selects the single-field recovery presentation. The query
// parameter is presentation-only: credentials are never read from it, and it
// has no effect on authentication, sessions, or redirects.
func loginRecoveryMode(r *http.Request) bool {
	return r.URL.Query().Get("method") == "recovery"
}

const (
	// loginInvalidCredentialsMessage is the single response for every
	// account-dependent authentication failure, including lockouts and
	// internal faults.
	loginInvalidCredentialsMessage = "Невірні облікові дані."
	// authInternalErrorEvent classifies an internal authentication fault
	// without logging identities, credentials, hashes, or backend errors.
	authInternalErrorEvent = "auth.login_internal_error"
)

func loginPage(service *auth.Service, now clock.Clock) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := service.ValidateSession(r.Context(), auth.SessionCookie(r)); err == nil {
			http.Redirect(w, r, "/admin/", http.StatusSeeOther)
			return
		}
		renderLogin(w, http.StatusOK, loginView{
			Action:       admin.LoginPath,
			RecoveryMode: loginRecoveryMode(r),
		})
	})
}

func loginSubmit(service *auth.Service, now clock.Clock, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recoveryMode := loginRecoveryMode(r)
		if err := r.ParseForm(); err != nil {
			renderLogin(w, http.StatusBadRequest, loginView{
				Action:       admin.LoginPath,
				RecoveryMode: recoveryMode,
				Error:        "Некоректний запит.",
			})
			return
		}
		if auth.CSRFOriginMismatch(r, r.Host) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		result, err := service.Authenticate(r.Context(), auth.Credentials{
			Username:     r.PostFormValue("username"),
			Password:     []byte(r.PostFormValue("password")),
			TOTPCode:     r.PostFormValue("totp"),
			RecoveryCode: r.PostFormValue("recovery"),
		})
		if err != nil {
			// Every account-dependent rejection, including lockout, renders
			// the same status and body. Only a fixed event marks an internal
			// fault, and it carries no identity, credentials, or raw error.
			if !errors.Is(err, auth.ErrInvalidCredentials) && !errors.Is(err, auth.ErrLocked) {
				logger.Error("admin authentication internal failure", "event", authInternalErrorEvent)
			}
			renderLogin(w, http.StatusUnauthorized, loginView{
				Action:       admin.LoginPath,
				RecoveryMode: recoveryMode,
				Error:        loginInvalidCredentialsMessage,
			})
			return
		}
		service.SetSessionCookie(w, result.SessionToken, result.ExpiresAt)
		if len(result.RecoveryCodes) > 0 {
			renderLogin(w, http.StatusOK, loginView{
				Action:        admin.LoginPath,
				RecoveryMode:  recoveryMode,
				Enrolled:      true,
				RecoveryCodes: result.RecoveryCodes,
			})
			return
		}
		http.Redirect(w, r, "/admin/", http.StatusSeeOther)
	})
}

func logoutSubmit(service *auth.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		session, err := service.ValidateSession(r.Context(), auth.SessionCookie(r))
		if err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		presented := r.Header.Get("X-CSRF-Token")
		if presented == "" {
			presented = r.PostFormValue("csrf_token")
		}
		// The composed logout lives outside the admin console's CSRF middleware,
		// so it validates the same session-bound token before revoking anything.
		if err := service.VerifyCSRF(session, presented); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if err := service.Logout(r.Context(), auth.SessionCookie(r)); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		service.ClearSessionCookie(w)
		http.Redirect(w, r, admin.LoginPath, http.StatusSeeOther)
	})
}

func renderLogin(w http.ResponseWriter, status int, view loginView) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
	w.WriteHeader(status)
	_ = loginTemplate.Execute(w, view)
}

// --- announcement adapters ---------------------------------------------------

type announcementRepository struct {
	db    *sql.DB
	clock clock.Clock
}

func (r *announcementRepository) InsertAnnouncement(ctx context.Context, a announcement.Announcement) error {
	adminID, err := r.adminID(ctx, a.CreatedBy)
	if err != nil {
		return err
	}
	now := formatTime(a.CreatedAt)
	_, err = r.db.ExecContext(ctx, `
INSERT INTO announcements(id,body,audience,emergency,state,scheduled_at,content_hash,previewed_at,
 expires_at,created_by,created_at,updated_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		a.ID, a.Body, a.Audience.String(), boolInt(a.Priority == announcement.PriorityEmergency),
		string(a.State), nullableTime(a.ScheduledAt), a.ContentHash, nullableTime(a.PreviewedAt),
		nullableTime(a.ExpiresAt), adminID, now, formatTime(a.UpdatedAt))
	if err != nil {
		return fmt.Errorf("app: insert announcement: %w", store.Translate(err))
	}
	return nil
}

func (r *announcementRepository) UpdateAnnouncement(ctx context.Context, a announcement.Announcement) error {
	_, err := r.db.ExecContext(ctx, `
UPDATE announcements SET body=?, audience=?, emergency=?, state=?, scheduled_at=?,
 content_hash=?, previewed_at=?, expires_at=?, updated_at=? WHERE id=?`,
		a.Body, a.Audience.String(), boolInt(a.Priority == announcement.PriorityEmergency),
		string(a.State), nullableTime(a.ScheduledAt), a.ContentHash, nullableTime(a.PreviewedAt),
		nullableTime(a.ExpiresAt), formatTime(a.UpdatedAt), a.ID)
	if err != nil {
		return fmt.Errorf("app: update announcement: %w", store.Translate(err))
	}
	return nil
}

func (r *announcementRepository) Announcement(ctx context.Context, id string) (announcement.Announcement, error) {
	row := r.db.QueryRowContext(ctx, announcementSelect+` WHERE a.id = ?`, id)
	item, err := scanAnnouncement(row)
	if errors.Is(err, sql.ErrNoRows) {
		return announcement.Announcement{}, apperr.ErrNotFound
	}
	if err != nil {
		return announcement.Announcement{}, fmt.Errorf("app: load announcement: %w", store.Translate(err))
	}
	return item, nil
}

func (r *announcementRepository) ListAnnouncements(ctx context.Context) ([]announcement.Announcement, error) {
	rows, err := r.db.QueryContext(ctx, announcementSelect+` ORDER BY a.created_at DESC, a.id DESC`)
	if err != nil {
		return nil, fmt.Errorf("app: list announcements: %w", store.Translate(err))
	}
	defer rows.Close()
	var items []announcement.Announcement
	for rows.Next() {
		item, err := scanAnnouncement(rows)
		if err != nil {
			return nil, fmt.Errorf("app: scan announcement: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read announcements: %w", err)
	}
	return items, nil
}

func (r *announcementRepository) FindActiveAnnouncement(ctx context.Context, contentHash string, audience announcement.Audience) (announcement.Announcement, bool, error) {
	row := r.db.QueryRowContext(ctx, announcementSelect+`
 WHERE a.content_hash = ? AND a.audience = ? AND a.state IN ('scheduled','dispatching')`, contentHash, audience.String())
	item, err := scanAnnouncement(row)
	if errors.Is(err, sql.ErrNoRows) {
		return announcement.Announcement{}, false, nil
	}
	if err != nil {
		return announcement.Announcement{}, false, fmt.Errorf("app: find announcement: %w", store.Translate(err))
	}
	return item, true, nil
}

const announcementSelect = `
SELECT a.id, a.body, a.audience, a.emergency, a.state, a.scheduled_at, a.expires_at,
 a.previewed_at, a.dispatch_started_at, a.content_hash, u.username, a.created_at, a.updated_at
FROM announcements a LEFT JOIN admin_users u ON u.id = a.created_by`

type rowScanner interface{ Scan(...any) error }

func scanAnnouncement(row rowScanner) (announcement.Announcement, error) {
	var (
		item                        announcement.Announcement
		audience, state, createdBy  string
		emergency                   int
		scheduled, expires, preview sql.NullString
		dispatchStarted             sql.NullString
		contentHash                 string
		created, updated            string
	)
	if err := row.Scan(&item.ID, &item.Body, &audience, &emergency, &state, &scheduled,
		&expires, &preview, &dispatchStarted, &contentHash, &createdBy, &created, &updated); err != nil {
		return announcement.Announcement{}, err
	}
	parsed, err := announcement.ParseAudience(audience)
	if err != nil {
		return announcement.Announcement{}, err
	}
	item.Audience = parsed
	item.Priority = announcement.PriorityNormal
	if emergency == 1 {
		item.Priority = announcement.PriorityEmergency
	}
	item.State = announcement.State(state)
	item.ContentHash = contentHash
	item.CreatedBy = createdBy
	item.ScheduledAt = parseNullable(scheduled)
	item.ExpiresAt = parseNullable(expires)
	item.PreviewedAt = parseNullable(preview)
	item.DispatchStartedAt = parseNullable(dispatchStarted)
	item.CreatedAt = parseTime(created)
	item.UpdatedAt = parseTime(updated)
	return item, nil
}

func (r *announcementRepository) InsertTemplate(ctx context.Context, t announcement.Template) error {
	_, err := r.db.ExecContext(ctx, `INSERT INTO announcement_templates(id,name,body,created_at,updated_at) VALUES (?,?,?,?,?)`,
		t.ID, t.Name, t.Body, formatTime(t.CreatedAt), formatTime(t.UpdatedAt))
	if err != nil {
		return fmt.Errorf("app: insert announcement template: %w", store.Translate(err))
	}
	return nil
}

func (r *announcementRepository) UpdateTemplate(ctx context.Context, t announcement.Template) error {
	result, err := r.db.ExecContext(ctx, `UPDATE announcement_templates SET name=?, body=?, updated_at=? WHERE id=? AND deleted_at IS NULL`,
		t.Name, t.Body, formatTime(t.UpdatedAt), t.ID)
	if err != nil {
		return fmt.Errorf("app: update announcement template: %w", store.Translate(err))
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("app: count updated announcement templates: %w", store.Translate(err))
	}
	if n == 0 {
		return apperr.ErrNotFound
	}
	return nil
}

func (r *announcementRepository) DeleteTemplate(ctx context.Context, id, actor string, at time.Time) (err error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("app: begin template deletion: %w", store.Translate(err))
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE announcement_templates SET deleted_at=? WHERE id=? AND deleted_at IS NULL`, at.UTC().Format("2006-01-02T15:04:05.000000000Z"), id)
	if err != nil {
		return fmt.Errorf("app: delete announcement template: %w", store.Translate(err))
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("app: count deleted announcement templates: %w", store.Translate(err))
	}
	if n == 0 {
		return apperr.ErrNotFound
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO audit_log(id,actor,action,outcome,subject_ref,created_at) VALUES (?,?,?,?,?,?)`,
		mustRandID(), actor, "announcement.template.delete", "success", id, formatTime(at))
	if err != nil {
		return fmt.Errorf("app: audit template deletion: %w", store.Translate(err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("app: commit template deletion: %w", store.Translate(err))
	}
	return nil
}

func (r *announcementRepository) Template(ctx context.Context, id string) (announcement.Template, error) {
	var t announcement.Template
	var created, updated string
	err := r.db.QueryRowContext(ctx, `SELECT id,name,body,created_at,updated_at FROM announcement_templates WHERE id=? AND deleted_at IS NULL`, id).
		Scan(&t.ID, &t.Name, &t.Body, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return announcement.Template{}, apperr.ErrNotFound
	}
	if err != nil {
		return announcement.Template{}, fmt.Errorf("app: load announcement template: %w", store.Translate(err))
	}
	t.CreatedAt, t.UpdatedAt = parseTime(created), parseTime(updated)
	return t, nil
}

func (r *announcementRepository) ListTemplates(ctx context.Context) ([]announcement.Template, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id,name,body,created_at,updated_at FROM announcement_templates WHERE deleted_at IS NULL ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("app: list announcement templates: %w", store.Translate(err))
	}
	defer rows.Close()
	var out []announcement.Template
	for rows.Next() {
		var t announcement.Template
		var created, updated string
		if err := rows.Scan(&t.ID, &t.Name, &t.Body, &created, &updated); err != nil {
			return nil, fmt.Errorf("app: scan announcement template: %w", err)
		}
		t.CreatedAt, t.UpdatedAt = parseTime(created), parseTime(updated)
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read announcement templates: %w", err)
	}
	return out, nil
}

func (r *announcementRepository) adminID(ctx context.Context, username string) (string, error) {
	var id string
	err := r.db.QueryRowContext(ctx, `SELECT id FROM admin_users WHERE username = ?`, username).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("app: resolve announcement actor: %w", store.Translate(err))
	}
	err = r.db.QueryRowContext(ctx, `SELECT id FROM admin_users ORDER BY created_at LIMIT 1`).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("app: no administrator provisioned: %w", apperr.ErrUnauthorized)
	}
	if err != nil {
		return "", fmt.Errorf("app: resolve announcement actor: %w", store.Translate(err))
	}
	return id, nil
}

type announcementDirectory struct{ db *sql.DB }

func (d *announcementDirectory) Members(ctx context.Context, audience announcement.Audience) ([]announcement.Member, error) {
	rows, err := d.db.QueryContext(ctx, `
SELECT p.user_id, p.region_id, p.operator_id, p.queue_key, p.active,
 u.blocked, u.deletion_requested, p.deletion_requested
FROM profiles p JOIN users u ON u.id = p.user_id`)
	if err != nil {
		return nil, fmt.Errorf("app: list announcement members: %w", store.Translate(err))
	}
	defer rows.Close()
	var members []announcement.Member
	for rows.Next() {
		var (
			member                        announcement.Member
			userID                        int64
			region, operator, queue       string
			active, blocked, userDeletion int
			profileDeletion               int
		)
		if err := rows.Scan(&userID, &region, &operator, &queue, &active,
			&blocked, &userDeletion, &profileDeletion); err != nil {
			return nil, fmt.Errorf("app: scan announcement member: %w", err)
		}
		member.UserID = identity.UserID(userID)
		member.Region = region
		member.Operator = operator
		member.Queue = queue
		member.Active = active == 1
		member.Blocked = blocked == 1 || userDeletion == 1
		member.DeletionRequested = userDeletion == 1 || profileDeletion == 1
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read announcement members: %w", err)
	}
	return members, nil
}

type announcementDispatcher struct {
	db       *sql.DB
	fanout   *delivery.Fanout
	renderer announcement.Renderer
}

func (d *announcementDispatcher) Enqueue(ctx context.Context, request announcement.DispatchRequest) (announcement.DispatchReport, error) {
	expires := request.ExpiresAt
	if expires.IsZero() {
		expires = request.ScheduledAt.Add(24 * time.Hour)
	}
	notBefore := request.ScheduledAt
	if notBefore.IsZero() {
		notBefore = time.Now().UTC()
	}
	report, err := d.fanout.Dispatch(ctx, delivery.FanoutRequest{
		AnnouncementID: request.AnnouncementID,
		Recipients:     request.Recipients,
		Kind:           "announcement",
		Text:           request.Text,
		PayloadHash:    request.ContentHash,
		NotBefore:      notBefore,
		ExpiresAt:      expires,
		Emergency:      request.Emergency,
		Quiet:          request.Quiet,
	})
	if err != nil {
		return announcement.DispatchReport{}, err
	}
	return announcement.DispatchReport{Enqueued: report.Created, Existing: report.Existing, Skipped: report.Skipped}, nil
}

func (d *announcementDispatcher) Resume(ctx context.Context, announcementID string) (announcement.DispatchReport, error) {
	rows, err := d.db.QueryContext(ctx, `SELECT user_id FROM announcement_recipients WHERE announcement_id = ? ORDER BY user_id`, announcementID)
	if err != nil {
		return announcement.DispatchReport{}, fmt.Errorf("app: list announcement recipients: %w", store.Translate(err))
	}
	var recipients []identity.UserID
	for rows.Next() {
		var userID int64
		if err := rows.Scan(&userID); err != nil {
			rows.Close()
			return announcement.DispatchReport{}, fmt.Errorf("app: scan announcement recipient: %w", err)
		}
		recipients = append(recipients, identity.UserID(userID))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return announcement.DispatchReport{}, fmt.Errorf("app: read announcement recipients: %w", err)
	}
	rows.Close()
	if len(recipients) == 0 {
		return announcement.DispatchReport{}, nil
	}

	var body, state string
	err = d.db.QueryRowContext(ctx, `SELECT body, state FROM announcements WHERE id = ?`, announcementID).Scan(&body, &state)
	if err != nil {
		return announcement.DispatchReport{}, fmt.Errorf("app: load resumable announcement: %w", store.Translate(err))
	}
	rendered, err := d.renderer.Render(body)
	if err != nil {
		return announcement.DispatchReport{}, err
	}
	report, err := d.fanout.Dispatch(ctx, delivery.FanoutRequest{
		AnnouncementID: announcementID,
		Recipients:     recipients,
		Kind:           "announcement",
		Text:           rendered.Text,
		PayloadHash:    announcement.ContentHash(rendered),
		NotBefore:      time.Now().UTC(),
		ExpiresAt:      time.Now().UTC().Add(24 * time.Hour),
		Quiet:          delivery.QuietDefer,
	})
	if err != nil {
		return announcement.DispatchReport{}, err
	}
	return announcement.DispatchReport{Enqueued: report.Created, Existing: report.Existing, Skipped: report.Skipped}, nil
}

func (d *announcementDispatcher) Cancel(ctx context.Context, announcementID string) (int, error) {
	return d.fanout.Cancel(ctx, announcementID)
}

func (d *announcementDispatcher) Progress(ctx context.Context, announcementID string) (announcement.Progress, error) {
	progress, err := d.fanout.Progress(ctx, announcementID)
	if err != nil {
		return announcement.Progress{}, err
	}
	return announcement.Progress{
		Total:     progress.Total,
		Pending:   progress.Pending,
		Delivered: progress.Delivered,
		Uncertain: progress.Uncertain,
		Failed:    progress.Failed,
		Skipped:   progress.Skipped,
		Blocked:   progress.Blocked,
		Cancelled: progress.Cancelled,
	}, nil
}

type announcementAudit struct{ db *sql.DB }

func (a *announcementAudit) Append(ctx context.Context, entry announcement.AuditEntry) error {
	_, err := a.db.ExecContext(ctx, `
INSERT INTO audit_log(id,actor,action,outcome,subject_ref,created_at,content_hash,audience,
 delivered_count,failed_count,skipped_count,cancelled_count,previous_content_hash)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		mustRandID(), entry.Actor, entry.Action, entry.Outcome, nullString(entry.SubjectRef),
		formatTime(entry.At), nullString(entry.ContentHash), entry.Audience.String(),
		entry.Delivered, entry.Failed, entry.Skipped, entry.Cancelled, nullString(entry.PreviousContentHash))
	if err != nil {
		return fmt.Errorf("app: append announcement audit: %w", store.Translate(err))
	}
	return nil
}

func mustRandID() string { return rand.Text() }

// --- admin announcement service ---------------------------------------------

type consoleAnnouncements struct {
	service *announcement.Service
	db      *sql.DB
}

func announcementActor(ctx context.Context) string {
	if session, ok := admin.SessionFrom(ctx); ok && session.Username != "" {
		return session.Username
	}
	return announcement.AuditActorSystem
}

func (c *consoleAnnouncements) Templates(ctx context.Context) ([]admin.AnnouncementTemplate, error) {
	items, err := c.service.Templates(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]admin.AnnouncementTemplate, 0, len(items))
	for _, item := range items {
		out = append(out, admin.AnnouncementTemplate{ID: item.ID, Name: item.Name, Body: item.Body})
	}
	return out, nil
}

func (c *consoleAnnouncements) DeleteTemplate(ctx context.Context, id string) error {
	session, ok := admin.SessionFrom(ctx)
	if !ok || session.Username == "" {
		return apperr.ErrUnauthorized
	}
	return c.service.DeleteTemplate(ctx, id, session.Username)
}

func (c *consoleAnnouncements) List(ctx context.Context) ([]admin.Announcement, error) {
	items, err := c.service.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]admin.Announcement, 0, len(items))
	for _, item := range items {
		progress, err := c.service.Progress(ctx, item.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, adminAnnouncement(item, progress))
	}
	return out, nil
}

func (c *consoleAnnouncements) Recent(ctx context.Context, limit int) ([]admin.Announcement, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := c.db.QueryContext(ctx, announcementSelect+`
 ORDER BY a.created_at DESC, a.id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("app: list recent announcements: %w", store.Translate(err))
	}
	var items []announcement.Announcement
	for rows.Next() {
		item, err := scanAnnouncement(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("app: scan recent announcement: %w", err)
		}
		items = append(items, item)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("app: read recent announcements: %w", store.Translate(err))
	}
	progress, err := c.recentProgress(ctx, items)
	if err != nil {
		return nil, err
	}
	out := make([]admin.Announcement, 0, len(items))
	for _, item := range items {
		out = append(out, adminAnnouncement(item, progress[item.ID]))
	}
	return out, nil
}

func (c *consoleAnnouncements) recentProgress(ctx context.Context, items []announcement.Announcement) (map[string]announcement.Progress, error) {
	out := make(map[string]announcement.Progress, len(items))
	args := make([]any, 0, len(items))
	for _, item := range items {
		switch item.State {
		case announcement.StateDispatching, announcement.StateCompleted, announcement.StateCancelled:
			args = append(args, item.ID)
		}
	}
	if len(args) == 0 {
		return out, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")
	rows, err := c.db.QueryContext(ctx, `
SELECT announcement_id, state, COUNT(*) FROM announcement_recipients
WHERE announcement_id IN (`+placeholders+`) GROUP BY announcement_id, state`, args...)
	if err != nil {
		return nil, fmt.Errorf("app: count recent announcement progress: %w", store.Translate(err))
	}
	defer rows.Close()
	for rows.Next() {
		var id, state string
		var count int
		if err := rows.Scan(&id, &state, &count); err != nil {
			return nil, fmt.Errorf("app: scan recent announcement progress: %w", err)
		}
		progress := out[id]
		progress.Total += count
		switch state {
		case "pending", "in_flight":
			progress.Pending += count
		case "sent":
			progress.Delivered += count
		case "uncertain":
			progress.Uncertain += count
		case "failed":
			progress.Failed += count
		case "skipped":
			progress.Skipped += count
		case "blocked":
			progress.Blocked += count
		case "cancelled":
			progress.Cancelled += count
		}
		out[id] = progress
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read recent announcement progress: %w", store.Translate(err))
	}
	return out, nil
}

func (c *consoleAnnouncements) Get(ctx context.Context, id string) (admin.Announcement, error) {
	item, err := c.service.Get(ctx, id)
	if err != nil {
		return admin.Announcement{}, err
	}
	progress, err := c.service.Progress(ctx, id)
	if err != nil {
		return admin.Announcement{}, err
	}
	return adminAnnouncement(item, progress), nil
}

func (c *consoleAnnouncements) Create(ctx context.Context, draft admin.AnnouncementDraft) (admin.Announcement, error) {
	parsed, err := parseAdminDraft(draft)
	if err != nil {
		return admin.Announcement{}, err
	}
	created, err := c.service.Create(ctx, announcementActor(ctx), parsed, announcement.CreateOptions{})
	if err != nil {
		return admin.Announcement{}, err
	}
	return adminAnnouncement(created, announcement.Progress{}), nil
}

func (c *consoleAnnouncements) Update(ctx context.Context, id string, draft admin.AnnouncementDraft) (admin.Announcement, error) {
	parsed, err := parseAdminDraft(draft)
	if err != nil {
		return admin.Announcement{}, err
	}
	updated, err := c.service.Update(ctx, announcementActor(ctx), id, parsed)
	if err != nil {
		return admin.Announcement{}, err
	}
	return adminAnnouncement(updated, announcement.Progress{}), nil
}

func (c *consoleAnnouncements) Preview(ctx context.Context, id string) (admin.AnnouncementPreview, error) {
	preview, err := c.service.Preview(ctx, announcementActor(ctx), id)
	if err != nil {
		return admin.AnnouncementPreview{}, err
	}
	return admin.AnnouncementPreview{Text: preview.Text, Audience: preview.Audience, Recipients: preview.Recipients}, nil
}

func (c *consoleAnnouncements) Schedule(ctx context.Context, id string, at time.Time) (admin.Announcement, error) {
	scheduled, err := c.service.Schedule(ctx, announcementActor(ctx), id, at)
	if err != nil {
		return admin.Announcement{}, err
	}
	return adminAnnouncement(scheduled, announcement.Progress{}), nil
}

func (c *consoleAnnouncements) Cancel(ctx context.Context, id string) (admin.Announcement, error) {
	cancelled, err := c.service.Cancel(ctx, announcementActor(ctx), id)
	if err != nil {
		return admin.Announcement{}, err
	}
	return adminAnnouncement(cancelled, announcement.Progress{}), nil
}

func (c *consoleAnnouncements) Duplicate(ctx context.Context, id string) (admin.Announcement, error) {
	item, err := c.service.Get(ctx, id)
	if err != nil {
		return admin.Announcement{}, err
	}
	created, err := c.service.Create(ctx, announcementActor(ctx), announcement.Draft{
		Body:     item.Body,
		Priority: item.Priority,
		Audience: item.Audience,
	}, announcement.CreateOptions{ConfirmDuplicate: true})
	if err != nil {
		return admin.Announcement{}, err
	}
	return adminAnnouncement(created, announcement.Progress{}), nil
}

func (c *consoleAnnouncements) FindActiveMatch(ctx context.Context, draft admin.AnnouncementDraft) (admin.Announcement, bool, error) {
	parsed, err := parseAdminDraft(draft)
	if err != nil {
		return admin.Announcement{}, false, err
	}
	match, found, err := c.service.FindActiveMatch(ctx, parsed)
	if err != nil || !found {
		return admin.Announcement{}, found, err
	}
	progress, err := c.service.Progress(ctx, match.ID)
	if err != nil {
		return admin.Announcement{}, false, err
	}
	return adminAnnouncement(match, progress), true, nil
}

func parseAdminDraft(draft admin.AnnouncementDraft) (announcement.Draft, error) {
	audience, err := announcement.ParseAudience(draft.Audience)
	if err != nil {
		return announcement.Draft{}, err
	}
	priority := announcement.PriorityNormal
	if draft.Emergency {
		priority = announcement.PriorityEmergency
	}
	return announcement.Draft{
		Body:        draft.Body,
		Priority:    priority,
		Audience:    audience,
		ScheduledAt: draft.ScheduledAt,
		ExpiresAt:   draft.ExpiresAt,
	}, nil
}

func adminAnnouncement(item announcement.Announcement, progress announcement.Progress) admin.Announcement {
	out := admin.Announcement{
		ID:              item.ID,
		Body:            item.Body,
		Audience:        item.Audience.String(),
		Emergency:       item.Priority == announcement.PriorityEmergency,
		State:           string(item.State),
		ScheduledAt:     item.ScheduledAt,
		ExpiresAt:       item.ExpiresAt,
		PreviewRecorded: item.PreviewedAt != nil,
		CreatedAt:       item.CreatedAt,
		UpdatedAt:       item.UpdatedAt,
		Total:           progress.Total,
		Sent:            progress.Delivered,
		Failed:          progress.Failed + progress.Uncertain,
		Uncertain:       progress.Uncertain,
		Pending:         progress.Pending,
	}
	return out
}

// --- health ------------------------------------------------------------------

type consoleHealth struct{ db *sql.DB }

func (h *consoleHealth) Health(ctx context.Context) (admin.HealthSnapshot, error) {
	var snapshot admin.HealthSnapshot
	snapshot.ActiveByRegion = make(map[model.RegionID]model.SourceID)
	snapshot.ActiveByOperator = make(map[model.RegionID]map[model.OperatorID]model.SourceID)
	type operatorSelection struct {
		source  model.SourceID
		present bool
	}
	selections := make(map[model.RegionID]map[model.OperatorID]operatorSelection)
	selectionRows, err := h.db.QueryContext(ctx, `
SELECT p.region_id, p.operator_id, c.source_id
FROM operator_policy p
JOIN regions r ON r.id = p.region_id AND r.enabled = 1
LEFT JOIN current_operator_observation c ON (c.region_id,c.operator_id)=(p.region_id,p.operator_id)
ORDER BY p.region_id, p.operator_id`)
	if err != nil {
		return admin.HealthSnapshot{}, fmt.Errorf("app: read operator selections: %w", store.Translate(err))
	}
	for selectionRows.Next() {
		var regionID, operatorID string
		var sourceID sql.NullString
		if err := selectionRows.Scan(&regionID, &operatorID, &sourceID); err != nil {
			selectionRows.Close()
			return admin.HealthSnapshot{}, fmt.Errorf("app: scan operator selection: %w", err)
		}
		region := model.RegionID(regionID)
		byOperator := selections[region]
		if byOperator == nil {
			byOperator = make(map[model.OperatorID]operatorSelection)
			selections[region] = byOperator
		}
		byOperator[model.OperatorID(operatorID)] = operatorSelection{
			source: model.SourceID(sourceID.String), present: sourceID.Valid,
		}
	}
	if err := errors.Join(selectionRows.Err(), selectionRows.Close()); err != nil {
		return admin.HealthSnapshot{}, fmt.Errorf("app: read operator selections: %w", store.Translate(err))
	}
	for _, region := range source.DefaultRegions() {
		byOperator := selections[region.ID]
		activeOperators := make(map[model.OperatorID]model.SourceID)
		uniform := len(byOperator) > 0
		var selected model.SourceID
		for operator, selection := range byOperator {
			if selection.present {
				activeOperators[operator] = selection.source
			}
			if !selection.present || selection.source == "" {
				uniform = false
				continue
			}
			if selected == "" {
				selected = selection.source
			} else if selected != selection.source {
				uniform = false
			}
		}
		if len(activeOperators) > 0 {
			snapshot.ActiveByOperator[region.ID] = activeOperators
		}
		if uniform && selected != "" {
			snapshot.ActiveByRegion[region.ID] = selected
		}
	}
	rows, err := h.db.QueryContext(ctx, `
SELECT source_id, region_id, operator_id, COALESCE(last_success_at,''), consecutive_failures,
 COALESCE(error_class,''), COALESCE(payload_version,''), declared, enabled,
 mapping_gaps, stale, incompatible, incompatible_count, COALESCE(unavailable_reason,''),
 COALESCE(source_role,''), COALESCE(fallback_reason,''),
 COALESCE(emergency_state,''), COALESCE(gav_state,''), COALESCE(sgav_state,''),
 gav_fetched_at, gav_first_observed_at, sgav_fetched_at, sgav_first_observed_at
FROM source_health ORDER BY source_id, region_id, operator_id`)
	if err != nil {
		return admin.HealthSnapshot{}, fmt.Errorf("app: read source health: %w", store.Translate(err))
	}
	for rows.Next() {
		var (
			health                         model.SourceHealth
			sourceID, regionID, operatorID string
			lastSuccess, errorClass        string
			payloadVersion, gaps           string
			unavailableReason              string
			declared, enabled              int
			stale, incompatible            int
			gavFetched, gavFirst           sql.NullString
			sgavFetched, sgavFirst         sql.NullString
		)
		if err := rows.Scan(&sourceID, &regionID, &operatorID, &lastSuccess, &health.ConsecutiveFailures,
			&errorClass, &payloadVersion, &declared, &enabled, &gaps, &stale, &incompatible,
			&health.IncompatibleCount, &unavailableReason, &health.Role, &health.FallbackReason,
			&health.EmergencyState, &health.GAVState, &health.SGAVState,
			&gavFetched, &gavFirst, &sgavFetched, &sgavFirst); err != nil {
			rows.Close()
			return admin.HealthSnapshot{}, fmt.Errorf("app: scan source health: %w", err)
		}
		health.Source = model.SourceID(sourceID)
		health.Region = model.RegionID(regionID)
		health.Operator = model.OperatorID(operatorID)
		health.ErrorClass = errorClass
		health.PayloadVersion = payloadVersion
		health.UnavailableReason = unavailableReason
		health.Declared = declared == 1
		health.Enabled = enabled == 1
		health.Stale = stale == 1
		health.Incompatible = incompatible == 1
		health.GAVFetchedAt = optionalTime(gavFetched)
		health.GAVFirstObservedAt = optionalTime(gavFirst)
		health.SGAVFetchedAt = optionalTime(sgavFetched)
		health.SGAVFirstObservedAt = optionalTime(sgavFirst)
		health.LastSuccessAt = parseTime(lastSuccess)
		if gaps != "" {
			_ = json.Unmarshal([]byte(gaps), &health.MappingGaps)
		}
		snapshot.Sources = append(snapshot.Sources, health)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return admin.HealthSnapshot{}, fmt.Errorf("app: read source health: %w", store.Translate(err))
	}
	// The embedded catalogue's Enabled value is only a default for catalogue
	// reconciliation. The durable regions row is the operator's current choice;
	// a missing row leaves enablement unknown, never enabled and never disabled.
	durableEnabled := make(map[model.RegionID]bool)
	enabledKnown := make(map[model.RegionID]bool)
	enabledRows, err := h.db.QueryContext(ctx, `SELECT id,enabled FROM regions`)
	if err != nil {
		return admin.HealthSnapshot{}, fmt.Errorf("app: read regional enablement: %w", store.Translate(err))
	}
	for enabledRows.Next() {
		var id string
		var enabled int
		if err := enabledRows.Scan(&id, &enabled); err != nil {
			enabledRows.Close()
			return admin.HealthSnapshot{}, fmt.Errorf("app: scan regional enablement: %w", err)
		}
		durableEnabled[model.RegionID(id)] = enabled == 1
		enabledKnown[model.RegionID(id)] = true
	}
	if err := errors.Join(enabledRows.Err(), enabledRows.Close()); err != nil {
		return admin.HealthSnapshot{}, fmt.Errorf("app: read regional enablement: %w", store.Translate(err))
	}
	for _, region := range source.DefaultRegions() {
		coverage := admin.RegionCoverage{ID: region.ID, Name: region.Name,
			EnabledKnown: enabledKnown[region.ID], Enabled: durableEnabled[region.ID]}
		for _, operator := range region.Operators {
			entry := admin.OperatorCoverage{ID: operator.ID, Name: operator.Name}
			for _, queue := range operator.Queues {
				entry.Queues = append(entry.Queues, string(queue.Key))
			}
			coverage.Operators = append(coverage.Operators, entry)
		}
		snapshot.Regions = append(snapshot.Regions, coverage)
	}
	return snapshot, nil
}

// --- support -----------------------------------------------------------------

type consoleSupport struct {
	db      *sql.DB
	privacy *privacy.Service
	photo   *telegramPhoto
}

func (s *consoleSupport) Search(ctx context.Context, actor, query string) ([]admin.SupportMatch, error) {
	value := strings.TrimSpace(query)
	if value == "" {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT id, COALESCE(username,''), display_name FROM users
WHERE COALESCE(username,'') LIKE ? OR display_name LIKE ? OR CAST(id AS TEXT) = ?
ORDER BY display_name, id LIMIT 20`, "%"+value+"%", "%"+value+"%", value)
	if err != nil {
		return nil, fmt.Errorf("app: search users: %w", store.Translate(err))
	}
	defer rows.Close()
	var matches []admin.SupportMatch
	var disclosed []int64
	for rows.Next() {
		var (
			match       admin.SupportMatch
			userID      int64
			username    string
			displayName string
		)
		if err := rows.Scan(&userID, &username, &displayName); err != nil {
			return nil, fmt.Errorf("app: scan user match: %w", err)
		}
		match.UserID = identity.UserID(userID)
		match.Username = username
		match.DisplayName = displayName
		matches = append(matches, match)
		disclosed = append(disclosed, userID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read user matches: %w", err)
	}
	if len(matches) == 0 {
		return nil, nil
	}
	// Every disclosed subject is audited before the matches are returned. The
	// row carries only an opaque reference, never the query or an identifier.
	if err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return auditDisclosedSubjects(ctx, tx, actor, "user.support.search", disclosed)
	}); err != nil {
		return nil, err
	}
	return matches, nil
}

// auditDisclosedSubjects audits each disclosed person under one opaque subject
// reference. It fails closed: any audit error aborts the whole disclosure.
func auditDisclosedSubjects(ctx context.Context, tx *sql.Tx, actor, action string, userIDs []int64) error {
	if strings.TrimSpace(actor) == "" {
		return &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("must not be empty")}
	}
	seen := make(map[int64]struct{}, len(userIDs))
	for _, userID := range userIDs {
		if _, ok := seen[userID]; ok {
			continue
		}
		seen[userID] = struct{}{}
		var ref string
		err := tx.QueryRowContext(ctx, `SELECT subject_ref FROM audit_subject_map WHERE user_id = ?`, userID).Scan(&ref)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			ref = rand.Text()
			if err := store.EnsureSubject(ctx, tx, ref, userID); err != nil {
				return err
			}
		case err != nil:
			return fmt.Errorf("app: look up audit subject: %w", store.Translate(err))
		}
		if err := store.Append(ctx, tx, actor, action, "allowed", ref); err != nil {
			return err
		}
	}
	return nil
}

func (s *consoleSupport) View(ctx context.Context, userID identity.UserID) (admin.SupportView, error) {
	var (
		view                                      admin.SupportView
		chatID                                    int64
		username, displayName, language, photoRef sql.NullString
		blocked, deletion                         int
		created, updated                          string
	)
	var storedID int64
	err := s.db.QueryRowContext(ctx, `
SELECT id, chat_id, username, display_name, language_code, photo_file_id, blocked,
 deletion_requested, created_at, updated_at FROM users WHERE id = ?`, int64(userID)).
		Scan(&storedID, &chatID, &username, &displayName, &language, &photoRef, &blocked, &deletion, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return admin.SupportView{}, apperr.ErrNotFound
	}
	if err != nil {
		return admin.SupportView{}, fmt.Errorf("app: load user: %w", store.Translate(err))
	}
	view.User = admin.SupportUser{
		ID:                identity.UserID(storedID),
		ChatID:            identity.ChatID(chatID),
		Username:          username.String,
		DisplayName:       displayName.String,
		LanguageCode:      language.String,
		HasPhoto:          photoRef.Valid && photoRef.String != "",
		PhotoFileRef:      photoRef.String,
		Blocked:           blocked == 1,
		DeletionRequested: deletion == 1,
		CreatedAt:         parseTime(created),
		UpdatedAt:         parseTime(updated),
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT profile_name, region_id, operator_id, queue_key, localities, lead_minutes,
 alert_prewarning, alert_start, alert_change, alert_cancel, alert_restoration,
 alert_tomorrow_publication, alert_tomorrow_revision, emergency_bypass,
 dnd_start, dnd_end, notifications_enabled, created_at, updated_at
FROM profiles WHERE user_id = ? AND active = 1
ORDER BY CASE profile_name WHEN 'home' THEN 1 WHEN 'work' THEN 2 ELSE 3 END`, int64(userID))
	if err != nil {
		return admin.SupportView{}, fmt.Errorf("app: load profiles: %w", store.Translate(err))
	}
	defer rows.Close()
	for rows.Next() {
		var (
			profile                        admin.SupportProfile
			queue                          string
			localities                     string
			leadMinutes                    int
			prewarning, start, change      int
			cancelAlert, restoration       int
			tomorrowPublication            int
			tomorrowRevision               int
			emergency                      int
			enabled                        int
			dndStart, dndEnd               sql.NullString
			profileCreated, profileUpdated string
		)
		if err := rows.Scan(&profile.Name, &profile.Region, &profile.Operator, &queue,
			&localities, &leadMinutes, &prewarning, &start, &change, &cancelAlert,
			&restoration, &tomorrowPublication, &tomorrowRevision, &emergency,
			&dndStart, &dndEnd, &enabled, &profileCreated, &profileUpdated); err != nil {
			return admin.SupportView{}, fmt.Errorf("app: load profiles: %w", store.Translate(err))
		}
		profile.Queue = queue
		profile.LeadMinutes = leadMinutes
		profile.EmergencyBypass = emergency == 1
		_ = json.Unmarshal([]byte(localities), &profile.Localities)
		for _, alert := range []struct {
			name string
			on   int
		}{
			{"prewarning", prewarning}, {"start", start}, {"change", change},
			{"cancel", cancelAlert}, {"restoration", restoration},
			{"tomorrow_publication", tomorrowPublication}, {"tomorrow_revision", tomorrowRevision},
		} {
			if alert.on == 1 {
				profile.Alerts = append(profile.Alerts, alert.name)
			}
		}
		if dndStart.Valid && dndEnd.Valid {
			profile.QuietHours = dndStart.String + "–" + dndEnd.String
		}
		// Silence is indefinite: notifications disabled with no resume instant.
		profile.Silenced = enabled == 0
		profile.CreatedAt = parseTime(profileCreated)
		profile.UpdatedAt = parseTime(profileUpdated)
		view.Profiles = append(view.Profiles, profile)
	}
	if err := rows.Err(); err != nil {
		return admin.SupportView{}, fmt.Errorf("app: load profiles: %w", store.Translate(err))
	}
	return view, nil
}

func (s *consoleSupport) Photo(ctx context.Context, fileRef string) (admin.Photo, error) {
	return s.photo.Fetch(ctx, fileRef)
}

func (s *consoleSupport) AuditAccess(ctx context.Context, actor string, userID identity.UserID) error {
	return s.privacy.AuditSupportAccess(ctx, actor, userID)
}

type confirmationSender struct{ api *telegram.API }

func (c *confirmationSender) Send(ctx context.Context, chatID identity.ChatID, text string) error {
	return c.api.SendMessage(ctx, chatID, text)
}

// telegramPhoto fetches a profile photo on demand; it is never persisted.
type telegramPhoto struct {
	token  string
	client *http.Client
}

func (t *telegramPhoto) Fetch(ctx context.Context, fileRef string) (admin.Photo, error) {
	if fileRef == "" {
		return admin.Photo{}, apperr.ErrNotFound
	}
	var file struct {
		FilePath string `json:"file_path"`
	}
	if err := t.call(ctx, "getFile", map[string]any{"file_id": fileRef}, &file); err != nil {
		return admin.Photo{}, err
	}
	if file.FilePath == "" {
		return admin.Photo{}, apperr.ErrNotFound
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"https://api.telegram.org/file/bot"+t.token+"/"+file.FilePath, nil)
	if err != nil {
		return admin.Photo{}, fmt.Errorf("app: build photo request: %w", err)
	}
	response, err := t.client.Do(request)
	if err != nil {
		return admin.Photo{}, fmt.Errorf("app: fetch photo: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return admin.Photo{}, fmt.Errorf("app: fetch photo: status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return admin.Photo{}, fmt.Errorf("app: read photo: %w", err)
	}
	return admin.Photo{Data: data, ContentType: response.Header.Get("Content-Type")}, nil
}

func (t *telegramPhoto) call(ctx context.Context, method string, payload, result any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://api.telegram.org/bot"+t.token+"/"+method, strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := t.client.Do(request)
	if err != nil {
		return fmt.Errorf("app: telegram %s: %w", method, err)
	}
	defer response.Body.Close()
	var envelope struct {
		OK     bool            `json:"ok"`
		Result json.RawMessage `json:"result"`
	}
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		return fmt.Errorf("app: decode telegram %s: %w", method, err)
	}
	if !envelope.OK {
		return fmt.Errorf("app: telegram %s rejected", method)
	}
	return json.Unmarshal(envelope.Result, result)
}

// --- deletions ---------------------------------------------------------------

type consoleDeletions struct {
	db      *sql.DB
	privacy *privacy.Service
}

func (d *consoleDeletions) PendingCount(ctx context.Context) (int, error) {
	var count int
	if err := d.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM deletion_requests WHERE state = 'pending'`).Scan(&count); err != nil {
		return 0, fmt.Errorf("app: count pending deletion requests: %w", store.Translate(err))
	}
	return count, nil
}

func (d *consoleDeletions) Pending(ctx context.Context, actor string) ([]admin.DeletionRequest, error) {
	requests, err := d.privacy.PendingDeletions(ctx)
	if err != nil {
		return nil, err
	}
	if len(requests) == 0 {
		return nil, nil
	}
	disclosed := make([]int64, 0, len(requests))
	out := make([]admin.DeletionRequest, 0, len(requests))
	for _, request := range requests {
		disclosed = append(disclosed, int64(request.UserID))
		out = append(out, admin.DeletionRequest{
			ID:          request.ID,
			UserID:      request.UserID,
			RequestedAt: request.RequestedAt,
			State:       request.State,
		})
	}
	// The queue discloses subjects, so every one is audited under an opaque
	// reference before the page data is released.
	if err := store.WithTx(ctx, d.db, func(tx *sql.Tx) error {
		return auditDisclosedSubjects(ctx, tx, actor, "user.deletion.list", disclosed)
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *consoleDeletions) Complete(ctx context.Context, actor string, userID identity.UserID) (admin.DeletionCompletion, error) {
	completion, err := d.privacy.CompleteDeletion(ctx, actor, userID)
	if err != nil {
		return admin.DeletionCompletion{}, err
	}
	out := admin.DeletionCompletion{UserID: completion.UserID, ConfirmationSent: completion.ConfirmationSent}
	if completion.ConfirmationError != nil {
		out.ConfirmationError = "Підтвердження не доставлено."
	}
	return out, nil
}

// --- retention ---------------------------------------------------------------

type consoleRetention struct {
	db       *sql.DB
	clock    clock.Clock
	defaults admin.RetentionSettings
}

func retentionDefaults(cfg config.Config) admin.RetentionSettings {
	deliveryDays, aggregateDays := 180, 730
	if cfg.DeliveryRetention > 0 {
		deliveryDays = int(cfg.DeliveryRetention.Hours() / 24)
	}
	if cfg.AggregateRetention > 0 {
		aggregateDays = int(cfg.AggregateRetention.Hours() / 24)
	}
	minGroup := cfg.MinAggregateGroup
	if minGroup <= 0 {
		minGroup = 5
	}
	return admin.RetentionSettings{DeliveryDays: deliveryDays, AggregateDays: aggregateDays, MinGroup: minGroup}
}

func (r *consoleRetention) Settings(ctx context.Context) (admin.RetentionSettings, error) {
	out := r.defaults
	for key, target := range map[string]*int{
		settingDeliveryDays:  &out.DeliveryDays,
		settingAggregateDays: &out.AggregateDays,
		settingMinGroup:      &out.MinGroup,
	} {
		var raw string
		err := r.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, key).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return admin.RetentionSettings{}, fmt.Errorf("app: read retention setting: %w", store.Translate(err))
		}
		if value, err := strconv.Atoi(raw); err == nil {
			*target = value
		}
	}
	return out, nil
}

func (r *consoleRetention) SaveSettings(ctx context.Context, actor string, settings admin.RetentionSettings) error {
	if settings.DeliveryDays < admin.MinRetentionDays || settings.DeliveryDays > admin.MaxRetentionDays {
		return &apperr.ValidationError{Field: "delivery_days", Err: fmt.Errorf("must be between %d and %d", admin.MinRetentionDays, admin.MaxRetentionDays)}
	}
	if settings.AggregateDays < admin.MinAggregateRetentionDays || settings.AggregateDays > admin.MaxAggregateRetentionDays {
		return &apperr.ValidationError{Field: "aggregate_days", Err: fmt.Errorf("must be between %d and %d", admin.MinAggregateRetentionDays, admin.MaxAggregateRetentionDays)}
	}
	if settings.MinGroup < admin.MinGroupFloor || settings.MinGroup > admin.MinGroupCeiling {
		return &apperr.ValidationError{Field: "min_group", Err: fmt.Errorf("must be between %d and %d", admin.MinGroupFloor, admin.MinGroupCeiling)}
	}
	now := formatTime(r.clock.Now().UTC())
	return store.WithTx(ctx, r.db, func(tx *sql.Tx) error {
		for key, value := range map[string]int{
			settingDeliveryDays:  settings.DeliveryDays,
			settingAggregateDays: settings.AggregateDays,
			settingMinGroup:      settings.MinGroup,
		} {
			if _, err := tx.ExecContext(ctx, `
INSERT INTO settings(key,value,updated_at) VALUES (?,?,?)
ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at`,
				key, strconv.Itoa(value), now); err != nil {
				return fmt.Errorf("app: save retention setting: %w", store.Translate(err))
			}
		}
		return store.Append(ctx, tx, actor, "retention.update", "saved", "")
	})
}

// --- analytics ---------------------------------------------------------------

type consoleAnalytics struct {
	db       *sql.DB
	clock    clock.Clock
	defaults admin.RetentionSettings
}

func (a *consoleAnalytics) Analytics(ctx context.Context) (admin.AnalyticsReport, error) {
	var report admin.AnalyticsReport
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT user_id) FROM profiles WHERE active = 1`).Scan(&report.ActiveProfiles); err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: count active profiles: %w", store.Translate(err))
	}
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(DISTINCT user_id) FROM intents WHERE kind LIKE 'alert%'`).Scan(&report.AlertsSent, &report.AlertUsers); err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: count alerts: %w", store.Translate(err))
	}
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(DISTINCT user_id) FROM deliveries`).Scan(&report.Deliveries, &report.DeliveryUsers); err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: count deliveries: %w", store.Translate(err))
	}
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM deliveries WHERE state = 'sent'`).Scan(&report.Delivered); err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: count delivered: %w", store.Translate(err))
	}
	if err := a.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(consecutive_failures),0) FROM source_health`).Scan(&report.SourceFailures); err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: count source failures: %w", store.Translate(err))
	}
	minGroup := a.defaults.MinGroup
	var stored int
	err := a.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingMinGroup).Scan(&stored)
	if err == nil && stored > 0 {
		minGroup = stored
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return admin.AnalyticsReport{}, fmt.Errorf("app: read minimum group: %w", store.Translate(err))
	}
	if minGroup <= 0 {
		minGroup = 5
	}
	report.MinGroup = minGroup

	rows, err := a.db.QueryContext(ctx, `SELECT region_id, COUNT(DISTINCT user_id) FROM profiles WHERE active = 1 GROUP BY region_id ORDER BY region_id`)
	if err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: group profiles by region: %w", store.Translate(err))
	}
	defer rows.Close()
	for rows.Next() {
		var stat admin.RegionStat
		if err := rows.Scan(&stat.Region, &stat.Profiles); err != nil {
			return admin.AnalyticsReport{}, fmt.Errorf("app: scan region stat: %w", err)
		}
		report.Regions = append(report.Regions, stat)
	}
	if err := rows.Err(); err != nil {
		return admin.AnalyticsReport{}, fmt.Errorf("app: read region stats: %w", err)
	}
	return report, nil
}

// --- audit -------------------------------------------------------------------

type consoleAudit struct{ db *sql.DB }

func (a *consoleAudit) Query(ctx context.Context, filter admin.AuditFilter) ([]admin.AuditEntry, error) {
	query := `SELECT id, actor, action, outcome, COALESCE(subject_ref,''), created_at FROM audit_log WHERE 1 = 1`
	var args []any
	if filter.Actor != "" {
		query += ` AND actor = ?`
		args = append(args, filter.Actor)
	}
	if filter.Action != "" {
		query += ` AND action = ?`
		args = append(args, filter.Action)
	}
	if filter.From != nil {
		query += ` AND created_at >= ?`
		args = append(args, formatTime(*filter.From))
	}
	if filter.To != nil {
		query += ` AND created_at <= ?`
		args = append(args, formatTime(*filter.To))
	}
	query += ` ORDER BY created_at DESC, id DESC LIMIT 500`
	rows, err := a.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("app: query audit log: %w", store.Translate(err))
	}
	defer rows.Close()
	var entries []admin.AuditEntry
	for rows.Next() {
		var entry admin.AuditEntry
		var created string
		if err := rows.Scan(&entry.ID, &entry.Actor, &entry.Action, &entry.Outcome, &entry.SubjectRef, &created); err != nil {
			return nil, fmt.Errorf("app: scan audit entry: %w", err)
		}
		entry.CreatedAt = parseTime(created)
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read audit log: %w", err)
	}
	return entries, nil
}

// --- helpers -----------------------------------------------------------------

func nullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return formatTime(*value)
}

func parseNullable(value sql.NullString) *time.Time {
	if !value.Valid || value.String == "" {
		return nil
	}
	parsed := parseTime(value.String)
	if parsed.IsZero() {
		return nil
	}
	return &parsed
}
