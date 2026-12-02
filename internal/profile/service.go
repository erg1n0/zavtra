package profile

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// DB is the subset of database/sql used by this package. *sql.DB satisfies it.
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// LocalityDirectory publishes verified per-region locality lists. A region
// without a verified list returns no entries; free-text localities are never
// accepted in their place.
type LocalityDirectory interface {
	Localities(ctx context.Context, region model.RegionID) ([]LocalityOption, error)
}

// HouseResult is the queue a supported voluntary house lookup resolves to. The
// entered address is not part of the result and is never persisted.
type HouseResult struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
	Locality string
}

// AddressLookup is an optional source capability. Implementations report
// whether a region supports address lookup and resolve an address to a queue.
type AddressLookup interface {
	SupportsAddressLookup(region model.RegionID) bool
	LookupHouse(ctx context.Context, region model.RegionID, operator model.OperatorID, address string) (HouseResult, error)
}

// IntentInvalidator lets profile changes cancel or re-evaluate pending alert
// intents for one user. The alert slice supplies the implementation.
//
// Invalidate applies a user-wide change such as a deletion and may touch every
// profile of the user. InvalidateProfile confines a scope change to the
// schedule work derived from one profile, so sibling slots keep their pending
// intents and queued digests.
type IntentInvalidator interface {
	Invalidate(ctx context.Context, userID identity.UserID, reason string) error
	InvalidateProfile(ctx context.Context, userID identity.UserID, profileID string, reason string) error
}

// LeadIntentRescheduler re-evaluates pending pre-warning intents for a new
// warning lead without creating a second intent for the same interval. The
// profile service prefers it over IntentInvalidator for lead changes so a
// warning keeps its identity and delivery row, and falls back to invalidation
// when an implementation does not support rescheduling.
type LeadIntentRescheduler interface {
	RescheduleLead(ctx context.Context, userID identity.UserID, minutes int, reason string) error
}

// Invalidation reasons recorded by the alert slice. Silence cancels a
// profile's backlog without writing member-level pause policy.
const (
	ReasonScopeChange = "scope_change"
	ReasonLeadChange  = "lead_change"
	ReasonDeletion    = "deletion_requested"
	ReasonSilence     = "silence"
)

// Options configures a Service.
type Options struct {
	Clock       clock.Clock
	Source      model.SourceID
	Localities  LocalityDirectory
	Lookup      AddressLookup
	Intents     IntentInvalidator
	LeadMinutes int
}

// Limits for independently configurable warning lead time.
const (
	MinLeadMinutes = 1
	MaxLeadMinutes = 120
	// DefaultLeadMinutes is the approved pre-outage warning lead.
	DefaultLeadMinutes = 15
)

// Service owns profile persistence, onboarding, and configuration.
type Service struct {
	db          DB
	clock       clock.Clock
	source      model.SourceID
	localities  LocalityDirectory
	lookup      AddressLookup
	intents     IntentInvalidator
	defaultLead int
}

// New returns a Service. A nil Clock uses the system clock.
func New(db DB, opts Options) (*Service, error) {
	if db == nil {
		return nil, fmt.Errorf("profile: nil database")
	}
	c := opts.Clock
	if c == nil {
		c = clock.SystemClock{}
	}
	lead := opts.LeadMinutes
	if lead == 0 {
		lead = DefaultLeadMinutes
	}
	if lead < MinLeadMinutes || lead > MaxLeadMinutes {
		return nil, fmt.Errorf("profile: lead minutes out of range")
	}
	return &Service{
		db:          db,
		clock:       c,
		source:      opts.Source,
		localities:  opts.Localities,
		lookup:      opts.Lookup,
		intents:     opts.Intents,
		defaultLead: lead,
	}, nil
}

func (s *Service) now() time.Time {
	return s.clock.Now().UTC().Truncate(time.Second)
}

func newID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate identifier: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

func parseTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse timestamp %q: %w", value, err)
	}
	return parsed.UTC(), nil
}

var errNoRows = sql.ErrNoRows

func translate(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return apperr.ErrNotFound
	}
	return err
}

func (s *Service) invalidate(ctx context.Context, userID identity.UserID, reason string) error {
	if s.intents == nil {
		return nil
	}
	if err := s.intents.Invalidate(ctx, userID, reason); err != nil {
		return fmt.Errorf("invalidate %s intents for user %d: %w", reason, userID, err)
	}
	return nil
}

// invalidateProfile cancels only the pending work derived from one active
// profile. A scope edit of Work must not close Home's change generation or
// cancel its pending warning, so the narrower call is mandatory here.
func (s *Service) invalidateProfile(ctx context.Context, userID identity.UserID, profileID string, reason string) error {
	if s.intents == nil {
		return nil
	}
	if profileID == "" {
		return fmt.Errorf("invalidate %s intents for user %d: empty profile", reason, userID)
	}
	if err := s.intents.InvalidateProfile(ctx, userID, profileID, reason); err != nil {
		return fmt.Errorf("invalidate %s intents for profile %s of user %d: %w", reason, profileID, userID, err)
	}
	return nil
}

func (s *Service) rescheduleLead(ctx context.Context, userID identity.UserID, minutes int) error {
	if s.intents == nil {
		return nil
	}
	if rescheduler, ok := s.intents.(LeadIntentRescheduler); ok {
		if err := rescheduler.RescheduleLead(ctx, userID, minutes, ReasonLeadChange); err != nil {
			return fmt.Errorf("reschedule %s intents for user %d: %w", ReasonLeadChange, userID, err)
		}
		return nil
	}
	return s.invalidate(ctx, userID, ReasonLeadChange)
}
