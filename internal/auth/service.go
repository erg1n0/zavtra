package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

// Authentication failures are deliberately generic. Callers render one message
// for every rejection so an attacker cannot learn whether an account exists,
// whether the password was right, or whether the second factor failed.
var (
	// ErrInvalidCredentials covers an unknown account, a wrong password, a
	// wrong or replayed second factor, and a used recovery code.
	ErrInvalidCredentials = fmt.Errorf("invalid credentials: %w", apperr.ErrUnauthorized)
	// ErrLocked reports the bounded lockout that follows repeated failures.
	// It applies identically to existing and unknown accounts.
	ErrLocked = fmt.Errorf("authentication locked: %w", apperr.ErrRateLimited)
	// ErrAlreadyProvisioned protects the single operator-controlled bootstrap.
	ErrAlreadyProvisioned = errors.New("administrator already provisioned")
	// ErrNoSession reports a missing, unknown, or revoked session.
	ErrNoSession = fmt.Errorf("no session: %w", apperr.ErrUnauthorized)
	// ErrSessionExpired reports an idle or absolute session expiry.
	ErrSessionExpired = fmt.Errorf("session expired: %w", apperr.ErrUnauthorized)
	// ErrCSRF reports a missing or invalid CSRF token on a state change.
	ErrCSRF = fmt.Errorf("invalid csrf token: %w", apperr.ErrUnauthorized)
	// ErrPasswordPolicy reports a password below the configured policy.
	ErrPasswordPolicy = fmt.Errorf("password does not meet the minimum requirements: %w", apperr.ErrUnauthorized)
	// ErrAdminNotFound reports an offline reset naming an administrator that
	// does not exist. It is distinct from online authentication failures so
	// the operator CLI can diagnose without changing any state.
	ErrAdminNotFound = fmt.Errorf("administrator does not exist: %w", apperr.ErrNotFound)
)

// Defaults for the security-sensitive lifetimes and thresholds. Production
// callers should pass explicit values from configuration.
const (
	DefaultIdleTimeout      = 30 * time.Minute
	DefaultAbsoluteTimeout  = 12 * time.Hour
	DefaultLockoutDuration  = 15 * time.Minute
	DefaultLockoutThreshold = 5
	DefaultRecoveryCodes    = 10
	MinPasswordLength       = 12
	// Unknown login attempts are retained for at most 1024 names and expire
	// after one lockout duration without an attempt. Oldest entries are evicted
	// under pressure; known administrator lockouts are stored independently.
	maxUnknownAttempts = 1024
)

// Config configures a Service. DB, SessionKey, and TOTPEncryptionKey are
// required; the remaining fields fall back to documented defaults.
type Config struct {
	DB                *sql.DB
	Clock             clock.Clock
	SessionKey        []byte
	TOTPEncryptionKey []byte
	Logger            *slog.Logger

	Params            Params
	Issuer            string
	RecoveryCodeCount int
	IdleTimeout       time.Duration
	AbsoluteTimeout   time.Duration
	LockoutThreshold  int
	LockoutDuration   time.Duration
	MinPasswordLength int
}

// Service owns administrator authentication.
type Service struct {
	db                *sql.DB
	logger            *slog.Logger
	clock             clock.Clock
	params            Params
	issuer            string
	sessionKey        []byte
	csrfKey           []byte
	recoveryPepper    []byte
	totpKey           []byte
	recoveryCount     int
	idleTimeout       time.Duration
	absoluteTimeout   time.Duration
	lockoutThreshold  int
	lockoutDuration   time.Duration
	minPasswordLength int
	dummyHash         string

	mu      sync.Mutex
	unknown map[[32]byte]attemptState
}

type attemptState struct {
	failures int
	lockedTo time.Time
	lastSeen time.Time
}

// Enrollment is the one-time material revealed when an administrator is
// provisioned. The secret is stored encrypted; only the operator sees it here.
type Enrollment struct {
	Username   string
	TOTPSecret string
	OtpauthURL string
}

// Credentials are one authentication attempt. A password alone never
// authenticates: TOTPCode or RecoveryCode is also required.
type Credentials struct {
	Username     string
	Password     []byte
	TOTPCode     string
	RecoveryCode string
}

// LoginResult carries the freshly issued session material. RecoveryCodes is
// non-empty only on the attempt that completes TOTP enrollment, because that
// is the only moment the plaintext codes exist.
type LoginResult struct {
	SessionToken  string
	CSRFToken     string
	Username      string
	ExpiresAt     time.Time
	EnrolledNow   bool
	RecoveryCodes []string
}

// Session is a validated administrator session.
type Session struct {
	AdminUserID string
	Username    string
	CSRFToken   string
	CreatedAt   time.Time
	LastSeenAt  time.Time
	ExpiresAt   time.Time
}

// New validates its configuration and returns a ready service. It fails rather
// than silently deriving weak keys.
func New(cfg Config) (*Service, error) {
	if cfg.DB == nil {
		return nil, fmt.Errorf("auth: database is required")
	}
	if len(cfg.SessionKey) == 0 {
		return nil, fmt.Errorf("auth: session key is required")
	}
	if len(cfg.TOTPEncryptionKey) == 0 {
		return nil, fmt.Errorf("auth: totp encryption key is required")
	}
	params := cfg.Params.withDefaults()
	if err := params.validate(); err != nil {
		return nil, fmt.Errorf("auth: %w", err)
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.SystemClock{}
	}
	if cfg.Issuer == "" {
		cfg.Issuer = TOTPIssuer
	}
	if cfg.RecoveryCodeCount == 0 {
		cfg.RecoveryCodeCount = DefaultRecoveryCodes
	}
	if cfg.RecoveryCodeCount < 5 || cfg.RecoveryCodeCount > 50 {
		return nil, fmt.Errorf("auth: recovery code count must be between 5 and 50")
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = DefaultIdleTimeout
	}
	if cfg.AbsoluteTimeout <= 0 {
		cfg.AbsoluteTimeout = DefaultAbsoluteTimeout
	}
	if cfg.AbsoluteTimeout <= cfg.IdleTimeout {
		return nil, fmt.Errorf("auth: absolute session timeout must exceed the idle timeout")
	}
	if cfg.LockoutThreshold <= 0 {
		cfg.LockoutThreshold = DefaultLockoutThreshold
	}
	if cfg.LockoutThreshold > 100 {
		return nil, fmt.Errorf("auth: lockout threshold must not exceed 100")
	}
	if cfg.LockoutDuration <= 0 {
		cfg.LockoutDuration = DefaultLockoutDuration
	}
	if cfg.MinPasswordLength <= 0 {
		cfg.MinPasswordLength = MinPasswordLength
	}
	if cfg.MinPasswordLength < 8 {
		return nil, fmt.Errorf("auth: minimum password length must be at least 8")
	}
	dummy, err := HashPassword([]byte("dummy-password-for-timing-equalization"), params)
	if err != nil {
		return nil, fmt.Errorf("auth: prepare timing hash: %w", err)
	}
	return &Service{
		db:                cfg.DB,
		clock:             cfg.Clock,
		params:            params,
		issuer:            cfg.Issuer,
		sessionKey:        deriveKey(cfg.SessionKey, sessionKeyInfo),
		csrfKey:           deriveKey(cfg.SessionKey, csrfKeyInfo),
		recoveryPepper:    deriveKey(cfg.SessionKey, recoveryInfo),
		totpKey:           deriveKey(cfg.TOTPEncryptionKey, totpKeyInfo),
		recoveryCount:     cfg.RecoveryCodeCount,
		idleTimeout:       cfg.IdleTimeout,
		absoluteTimeout:   cfg.AbsoluteTimeout,
		lockoutThreshold:  cfg.LockoutThreshold,
		lockoutDuration:   cfg.LockoutDuration,
		minPasswordLength: cfg.MinPasswordLength,
		logger:            cfg.Logger,
		dummyHash:         dummy,
		unknown:           make(map[[32]byte]attemptState),
	}, nil
}

// Provision creates the first administrator. It is reachable only through the
// operator-controlled CLI path: there is no web registration and no default
// account, and a second call is refused.
func (s *Service) Provision(ctx context.Context, username string, password []byte) (Enrollment, error) {
	username = strings.TrimSpace(username)
	if err := s.validateUsername(username); err != nil {
		return Enrollment{}, err
	}
	if err := s.validatePassword(password); err != nil {
		return Enrollment{}, err
	}
	secret, err := GenerateTOTPSecret()
	if err != nil {
		return Enrollment{}, err
	}
	sealed, err := s.sealSecret([]byte(secret))
	if err != nil {
		return Enrollment{}, err
	}
	hash, err := HashPassword(password, s.params)
	if err != nil {
		return Enrollment{}, err
	}
	id, err := newUUID()
	if err != nil {
		return Enrollment{}, err
	}
	now := s.clock.Now().UTC()
	err = store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		existing, err := countAdmins(ctx, tx)
		if err != nil {
			return err
		}
		if existing > 0 {
			return ErrAlreadyProvisioned
		}
		if err := insertAdmin(ctx, tx, id, username, hash, sealed, now); err != nil {
			return err
		}
		return store.Append(ctx, tx, id, "auth.bootstrap", "success", "")
	})
	if err != nil {
		return Enrollment{}, err
	}
	return Enrollment{
		Username:   username,
		TOTPSecret: secret,
		OtpauthURL: OtpauthURL(s.issuer, username, secret),
	}, nil
}

// Authenticate verifies the password and exactly one second factor. Failure
// outcomes are indistinguishable to the caller.
func (s *Service) Authenticate(ctx context.Context, creds Credentials) (LoginResult, error) {
	username := strings.TrimSpace(creds.Username)
	now := s.clock.Now().UTC()

	var result LoginResult
	var authErr error
	txErr := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		admin, err := getAdminByUsername(ctx, tx, username)
		if errors.Is(err, sql.ErrNoRows) {
			// Spend the same password hashing work as any other rejection so
			// an unknown username is not obvious from server effort alone,
			// including while that name is treated as locked.
			_, _ = VerifyPassword(s.dummyHash, creds.Password)
			locked, lockoutStarted := s.noteUnknownFailure(username, now)
			if err := store.Append(ctx, tx, "unknown", "auth.login_failure", "invalid", ""); err != nil {
				return err
			}
			authErr = ErrInvalidCredentials
			if lockoutStarted {
				if err := store.Append(ctx, tx, "unknown", "auth.lockout", "threshold_reached", ""); err != nil {
					return err
				}
			}
			if locked {
				authErr = ErrLocked
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("load administrator: %w", translate(err))
		}
		if admin.Disabled {
			// Spend the same password hashing work as any other rejection so
			// the disabled state is not obvious from server effort alone.
			_, _ = VerifyPassword(s.dummyHash, creds.Password)
			if err := store.Append(ctx, tx, admin.ID, "auth.login_failure", "disabled", ""); err != nil {
				return err
			}
			authErr = ErrInvalidCredentials
			return nil
		}
		failures := admin.FailedAttempts
		if admin.LockedUntil != nil {
			if now.Before(*admin.LockedUntil) {
				_, _ = VerifyPassword(s.dummyHash, creds.Password)
				if err := store.Append(ctx, tx, admin.ID, "auth.login_failure", "locked", ""); err != nil {
					return err
				}
				authErr = ErrLocked
				return nil
			}
			failures = 0
		}
		passwordOK, err := VerifyPassword(admin.PasswordHash, creds.Password)
		if err != nil {
			// A corrupt stored hash must not skip the dummy verification and
			// failure accounting every other rejection performs, or the
			// imbalance would reveal that the account exists. Count the
			// failure, let the transaction commit, and only then report the
			// internal fault; the caller renders it as a generic rejection.
			_, _ = VerifyPassword(s.dummyHash, creds.Password)
			if registerErr := s.registerFailure(ctx, tx, admin, failures, now, "invalid_password_hash"); registerErr != nil {
				return registerErr
			}
			authErr = fmt.Errorf("verify password: %w", err)
			return nil
		}
		if !passwordOK {
			if err := s.registerFailure(ctx, tx, admin, failures, now, "invalid_password"); err != nil {
				return err
			}
			authErr = ErrInvalidCredentials
			return nil
		}

		// Second factor. A correct password alone is never enough.
		var usedStep int64
		var hasStep bool
		var usedRecovery bool
		switch {
		case strings.TrimSpace(creds.TOTPCode) != "":
			if !admin.HasSecret {
				return fmt.Errorf("administrator has no totp secret")
			}
			secret, err := s.openSecret(admin.TOTPSecret)
			if err != nil {
				return err
			}
			if replayStep, validNow, err := VerifyTOTP(string(secret), creds.TOTPCode, now, -1); err != nil {
				return err
			} else if validNow && replayStep <= admin.LastTOTPStep {
				if err := s.registerFailure(ctx, tx, admin, failures, now, "totp_replay"); err != nil {
					return err
				}
				authErr = ErrInvalidCredentials
				return nil
			}
			step, ok, err := VerifyTOTP(string(secret), creds.TOTPCode, now, admin.LastTOTPStep)
			if err != nil {
				return err
			}
			if !ok {
				if err := s.registerFailure(ctx, tx, admin, failures, now, "invalid_totp"); err != nil {
					return err
				}
				authErr = ErrInvalidCredentials
				return nil
			}
			usedStep, hasStep = step, true
		case strings.TrimSpace(creds.RecoveryCode) != "":
			hash, err := s.recoveryCodeHash(creds.RecoveryCode)
			if err != nil {
				if err := s.registerFailure(ctx, tx, admin, failures, now, "invalid_recovery"); err != nil {
					return err
				}
				authErr = ErrInvalidCredentials
				return nil
			}
			consumed, err := consumeRecoveryCode(ctx, tx, admin.ID, hash, now)
			if err != nil {
				return err
			}
			if !consumed {
				if err := s.registerFailure(ctx, tx, admin, failures, now, "invalid_recovery"); err != nil {
					return err
				}
				authErr = ErrInvalidCredentials
				return nil
			}
			usedRecovery = true
		default:
			if err := s.registerFailure(ctx, tx, admin, failures, now, "missing_second_factor"); err != nil {
				return err
			}
			authErr = ErrInvalidCredentials
			return nil
		}

		if err := resetAttempts(ctx, tx, admin.ID, now); err != nil {
			return err
		}
		enrollmentNow := admin.LastTOTPStep < 0
		if hasStep {
			if err := setLastTOTPStep(ctx, tx, admin.ID, usedStep, now); err != nil {
				return err
			}
		}

		token, err := newToken(sessionTokenLen)
		if err != nil {
			return err
		}
		csrf := s.csrfTokenFor(token)
		expires := now.Add(s.absoluteTimeout)
		if err := insertSession(ctx, tx, s.sessionTokenHash(token), admin.ID, s.csrfTokenHash(csrf), now, expires); err != nil {
			return err
		}
		if err := store.Append(ctx, tx, admin.ID, "auth.login_success", "success", ""); err != nil {
			return err
		}
		result = LoginResult{
			SessionToken: token,
			CSRFToken:    csrf,
			Username:     admin.Username,
			ExpiresAt:    expires,
			EnrolledNow:  enrollmentNow,
		}
		if enrollmentNow {
			codes, err := s.issueRecoveryCodes(ctx, tx, admin.ID, now)
			if err != nil {
				return err
			}
			if err := store.Append(ctx, tx, admin.ID, "auth.mfa_enrolled", "success", ""); err != nil {
				return err
			}
			result.RecoveryCodes = codes
		}
		if usedRecovery {
			if err := store.Append(ctx, tx, admin.ID, "auth.recovery_code_used", "success", ""); err != nil {
				return err
			}
		}
		return nil
	})
	if txErr != nil {
		return LoginResult{}, txErr
	}
	if authErr != nil {
		return LoginResult{}, authErr
	}
	return result, nil
}

// registerFailure records a failed attempt and applies the bounded lockout.
func (s *Service) registerFailure(ctx context.Context, tx *sql.Tx, admin adminRecord, failures int, now time.Time, outcome string) error {
	failures++
	auditErr := store.Append(ctx, tx, admin.ID, "auth.login_failure", outcome, "")
	if auditErr != nil {
		return auditErr
	}
	if failures >= s.lockoutThreshold {
		until := now.Add(s.lockoutDuration)
		if err := updateAttempts(ctx, tx, admin.ID, failures, &until, now); err != nil {
			return err
		}
		if err := store.Append(ctx, tx, admin.ID, "auth.lockout", "threshold_reached", ""); err != nil {
			return err
		}
		return nil
	}
	if err := updateAttempts(ctx, tx, admin.ID, failures, nil, now); err != nil {
		return err
	}
	return nil
}

// noteUnknownFailure applies the same threshold and lockout to usernames that
// do not exist, so the response cannot be used to enumerate accounts. It
// reports whether the account is locked and whether this attempt began the
// lockout, so callers record the transition exactly once.
func (s *Service) noteUnknownFailure(username string, now time.Time) (locked, lockoutStarted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := sha256.Sum256([]byte(username))
	for k, entry := range s.unknown {
		if !now.Before(entry.lastSeen.Add(s.lockoutDuration)) && !now.Before(entry.lockedTo) {
			delete(s.unknown, k)
		}
	}
	state, exists := s.unknown[key]
	if !exists && len(s.unknown) >= maxUnknownAttempts {
		var oldest [32]byte
		var oldestTime time.Time
		for k, entry := range s.unknown {
			if oldestTime.IsZero() || entry.lastSeen.Before(oldestTime) {
				oldest, oldestTime = k, entry.lastSeen
			}
		}
		delete(s.unknown, oldest)
	}
	state.lastSeen = now
	if !state.lockedTo.IsZero() && now.Before(state.lockedTo) {
		s.unknown[key] = state
		return true, false
	}
	if !state.lockedTo.IsZero() {
		state = attemptState{lastSeen: now}
	}
	state.failures++
	if state.failures >= s.lockoutThreshold {
		state.lockedTo = now.Add(s.lockoutDuration)
		s.unknown[key] = state
		return true, true
	}
	s.unknown[key] = state
	return false, false
}

// ValidateSession checks revocation, absolute expiry, and idle expiry, then
// slides the idle window.
func (s *Service) ValidateSession(ctx context.Context, token string) (Session, error) {
	if strings.TrimSpace(token) == "" {
		return Session{}, ErrNoSession
	}
	now := s.clock.Now().UTC()
	hash := s.sessionTokenHash(token)
	var out Session
	var authErr error
	txErr := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		record, err := getSession(ctx, tx, hash)
		if errors.Is(err, sql.ErrNoRows) {
			authErr = ErrNoSession
			return nil
		}
		if err != nil {
			return s.sessionFault(ctx, actionSessionValidate, "session", fmt.Errorf("load session: %w", translate(err)))
		}
		if record.Revoked {
			authErr = ErrNoSession
			return nil
		}
		if !now.Before(record.ExpiresAt) {
			if err := revokeSession(ctx, tx, hash, now); err != nil {
				return s.sessionFault(ctx, actionSessionValidate, "session", err)
			}
			if err := store.Append(ctx, tx, record.AdminUserID, "auth.session_revoked", "absolute_expiry", ""); err != nil {
				return s.sessionFault(ctx, actionSessionValidate, "audit", err)
			}
			authErr = ErrSessionExpired
			return nil
		}
		if now.Sub(record.LastSeenAt) > s.idleTimeout {
			if err := revokeSession(ctx, tx, hash, now); err != nil {
				return s.sessionFault(ctx, actionSessionValidate, "session", err)
			}
			if err := store.Append(ctx, tx, record.AdminUserID, "auth.session_revoked", "idle_expiry", ""); err != nil {
				return s.sessionFault(ctx, actionSessionValidate, "audit", err)
			}
			authErr = ErrSessionExpired
			return nil
		}
		if err := touchSession(ctx, tx, hash, now); err != nil {
			return s.sessionFault(ctx, actionSessionValidate, "session", err)
		}
		out = Session{
			AdminUserID: record.AdminUserID,
			Username:    record.Username,
			CSRFToken:   s.csrfTokenFor(token),
			CreatedAt:   record.CreatedAt,
			LastSeenAt:  now,
			ExpiresAt:   record.ExpiresAt,
		}
		return nil
	})
	if txErr != nil {
		return Session{}, s.sessionFault(ctx, actionSessionValidate, "transaction", txErr)
	}
	if authErr != nil {
		return Session{}, authErr
	}
	return out, nil
}

// VerifyCSRF checks the token against the one bound to the session. It is
// required for every state-changing request.
func (s *Service) VerifyCSRF(session Session, presented string) error {
	presented = strings.TrimSpace(presented)
	if presented == "" || session.CSRFToken == "" {
		return ErrCSRF
	}
	if subtle.ConstantTimeCompare([]byte(session.CSRFToken), []byte(presented)) != 1 {
		return ErrCSRF
	}
	return nil
}

// Logout revokes the session. It is idempotent and does not reveal whether the
// token existed.
func (s *Service) Logout(ctx context.Context, token string) error {
	if strings.TrimSpace(token) == "" {
		return nil
	}
	now := s.clock.Now().UTC()
	hash := s.sessionTokenHash(token)
	txErr := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		record, err := getSession(ctx, tx, hash)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return s.sessionFault(ctx, actionSessionLogout, "session", fmt.Errorf("load session: %w", translate(err)))
		}
		if record.Revoked {
			return nil
		}
		if err := revokeSession(ctx, tx, hash, now); err != nil {
			return s.sessionFault(ctx, actionSessionLogout, "session", err)
		}
		return s.sessionFault(ctx, actionSessionLogout, "audit", store.Append(ctx, tx, record.AdminUserID, "auth.logout", "success", ""))
	})
	if txErr != nil {
		return s.sessionFault(ctx, actionSessionLogout, "transaction", txErr)
	}
	return nil
}

// ResetPassword is the offline credential reset used by adminctl password. It
// is not reachable over HTTP or Telegram and requires an existing
// administrator. It validates the password policy, stores a fresh salted
// Argon2id hash, revokes every active session of that administrator, and
// appends a secret-free audit event. TOTP enrollment, recovery codes, profile
// rows, and delivery state are never touched.
//
// The operator must establish exclusive database access and a verified stopped
// backup first; this method cannot verify those host-level preconditions. All
// changes happen in one transaction, so any error leaves the prior hash,
// sessions, and audit rows intact.
func (s *Service) ResetPassword(ctx context.Context, username string, password []byte) error {
	if err := s.validatePassword(password); err != nil {
		return err
	}
	username = strings.TrimSpace(username)
	hash, err := HashPassword(password, s.params)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	now := s.clock.Now().UTC()
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		admin, err := getAdminByUsername(ctx, tx, username)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrAdminNotFound
		}
		if err != nil {
			return fmt.Errorf("load administrator: %w", translate(err))
		}
		if err := setPasswordHash(ctx, tx, admin.ID, hash, now); err != nil {
			return err
		}
		revoked, err := revokeOtherSessions(ctx, tx, admin.ID, "", now)
		if err != nil {
			return err
		}
		if err := store.Append(ctx, tx, admin.ID, "auth.password_reset", "success", ""); err != nil {
			return err
		}
		if revoked > 0 {
			return store.Append(ctx, tx, admin.ID, "auth.session_revoked", "credential_change", "")
		}
		return nil
	})
}

// ChangePassword re-verifies the current password, stores a new salted hash,
// and revokes every other session of the account.
func (s *Service) ChangePassword(ctx context.Context, sessionToken string, current, next []byte) error {
	if err := s.validatePassword(next); err != nil {
		return err
	}
	now := s.clock.Now().UTC()
	hash := s.sessionTokenHash(sessionToken)
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		admin, err := s.activeAdmin(ctx, tx, hash, now)
		if err != nil {
			return err
		}
		ok, err := VerifyPassword(admin.PasswordHash, current)
		if err != nil {
			return fmt.Errorf("verify password: %w", err)
		}
		if !ok {
			if err := store.Append(ctx, tx, admin.ID, "auth.password_change", "invalid_password", ""); err != nil {
				return err
			}
			return ErrInvalidCredentials
		}
		newHash, err := HashPassword(next, s.params)
		if err != nil {
			return err
		}
		if err := setPasswordHash(ctx, tx, admin.ID, newHash, now); err != nil {
			return err
		}
		revoked, err := revokeOtherSessions(ctx, tx, admin.ID, hash, now)
		if err != nil {
			return err
		}
		if err := store.Append(ctx, tx, admin.ID, "auth.password_change", "success", ""); err != nil {
			return err
		}
		if revoked > 0 {
			return store.Append(ctx, tx, admin.ID, "auth.session_revoked", "credential_change", "")
		}
		return nil
	})
}

// RegenerateRecoveryCodes issues a fresh set, invalidating every previous code,
// and returns the plaintext codes for one-time display.
func (s *Service) RegenerateRecoveryCodes(ctx context.Context, sessionToken string) ([]string, error) {
	now := s.clock.Now().UTC()
	hash := s.sessionTokenHash(sessionToken)
	var codes []string
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		admin, err := s.activeAdmin(ctx, tx, hash, now)
		if err != nil {
			return err
		}
		if err := deleteRecoveryCodes(ctx, tx, admin.ID); err != nil {
			return err
		}
		codes, err = s.issueRecoveryCodes(ctx, tx, admin.ID, now)
		if err != nil {
			return err
		}
		if _, err := revokeOtherSessions(ctx, tx, admin.ID, hash, now); err != nil {
			return err
		}
		if err := store.Append(ctx, tx, admin.ID, "auth.recovery_codes_regenerated", "success", ""); err != nil {
			return err
		}
		return store.Append(ctx, tx, admin.ID, "auth.session_revoked", "credential_change", "")
	})
	if err != nil {
		return nil, err
	}
	return codes, nil
}

// RemainingRecoveryCodes reports how many unused codes exist without revealing
// their values, and audits the access.
func (s *Service) RemainingRecoveryCodes(ctx context.Context, sessionToken string) (int, error) {
	now := s.clock.Now().UTC()
	hash := s.sessionTokenHash(sessionToken)
	var remaining int
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		admin, err := s.activeAdmin(ctx, tx, hash, now)
		if err != nil {
			return err
		}
		remaining, err = countUnusedRecoveryCodes(ctx, tx, admin.ID)
		if err != nil {
			return err
		}
		return store.Append(ctx, tx, admin.ID, "auth.recovery_codes_viewed", "success", "")
	})
	if err != nil {
		return 0, err
	}
	return remaining, nil
}

// RevokeAllSessions revokes every active session of an administrator and
// records the event.
func (s *Service) RevokeAllSessions(ctx context.Context, adminUserID string) error {
	now := s.clock.Now().UTC()
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		revoked, err := revokeOtherSessions(ctx, tx, adminUserID, "", now)
		if err != nil {
			return err
		}
		if revoked == 0 {
			return nil
		}
		return store.Append(ctx, tx, adminUserID, "auth.session_revoked", "all_sessions", "")
	})
}

// activeAdmin resolves a valid session inside the caller's transaction.
func (s *Service) activeAdmin(ctx context.Context, tx *sql.Tx, tokenHash string, now time.Time) (adminRecord, error) {
	record, err := getSession(ctx, tx, tokenHash)
	if errors.Is(err, sql.ErrNoRows) {
		return adminRecord{}, ErrNoSession
	}
	if err != nil {
		return adminRecord{}, fmt.Errorf("load session: %w", translate(err))
	}
	if record.Revoked || !now.Before(record.ExpiresAt) || now.Sub(record.LastSeenAt) > s.idleTimeout {
		return adminRecord{}, ErrSessionExpired
	}
	admin, err := getAdminByID(ctx, tx, record.AdminUserID)
	if errors.Is(err, sql.ErrNoRows) {
		return adminRecord{}, ErrNoSession
	}
	if err != nil {
		return adminRecord{}, fmt.Errorf("load administrator: %w", translate(err))
	}
	if admin.Disabled {
		return adminRecord{}, ErrNoSession
	}
	if err := touchSession(ctx, tx, tokenHash, now); err != nil {
		return adminRecord{}, err
	}
	return admin, nil
}

func (s *Service) issueRecoveryCodes(ctx context.Context, tx *sql.Tx, adminID string, now time.Time) ([]string, error) {
	codes, err := generateRecoveryCodes(s.recoveryCount)
	if err != nil {
		return nil, err
	}
	hashes := make([]string, 0, len(codes))
	for _, code := range codes {
		hash, err := s.recoveryCodeHash(code)
		if err != nil {
			return nil, err
		}
		hashes = append(hashes, hash)
	}
	if err := insertRecoveryCodes(ctx, tx, adminID, hashes, now); err != nil {
		return nil, err
	}
	return codes, nil
}

func (s *Service) validateUsername(username string) error {
	if username == "" {
		return fmt.Errorf("username is required")
	}
	if len(username) > 64 {
		return fmt.Errorf("username must not exceed 64 characters")
	}
	for _, r := range username {
		if r < 0x20 || r == 0x7f || r == ' ' {
			return fmt.Errorf("username must not contain control characters or spaces")
		}
	}
	return nil
}

func (s *Service) validatePassword(password []byte) error {
	if len(password) < s.minPasswordLength {
		return fmt.Errorf("%w: at least %d characters are required", ErrPasswordPolicy, s.minPasswordLength)
	}
	if len(password) > 1024 {
		return fmt.Errorf("%w: at most 1024 bytes are allowed", ErrPasswordPolicy)
	}
	return nil
}

func translate(err error) error { return store.Translate(err) }
