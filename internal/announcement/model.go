package announcement

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"

	"energy-mk/internal/apperr"
)

// Priority decides whether quiet hours and manual pause apply. Emergency
// announcements bypass those settings only for users who opted in; every other
// recipient still follows the normal rules.
type Priority string

// Canonical priorities.
const (
	PriorityNormal    Priority = "normal"
	PriorityEmergency Priority = "emergency"
)

// Valid reports whether the priority is canonical.
func (p Priority) Valid() bool { return p == PriorityNormal || p == PriorityEmergency }

// State is the announcement lifecycle state.
type State string

// Canonical lifecycle states. Content is immutable once dispatching starts.
const (
	StateDraft       State = "draft"
	StateScheduled   State = "scheduled"
	StateDispatching State = "dispatching"
	StateCompleted   State = "completed"
	StateCancelled   State = "cancelled"
)

// Active reports whether the announcement is still a candidate for dispatch.
// Only scheduled and dispatching announcements are active for duplicate
// detection: a draft has not been committed to delivery.
func (s State) Active() bool { return s == StateScheduled || s == StateDispatching }

// Announcement is one authored announcement and its lifecycle metadata.
type Announcement struct {
	ID                string
	Body              string
	ContentHash       string
	Priority          Priority
	Audience          Audience
	State             State
	ScheduledAt       *time.Time
	ExpiresAt         *time.Time
	PreviewedAt       *time.Time
	DispatchStartedAt *time.Time
	CreatedBy         string
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// Draft is authored announcement content before it is stored. ScheduledAt and
// ExpiresAt are absolute instants; the console parses and displays them in
// Europe/Kyiv.
type Draft struct {
	Body        string
	Priority    Priority
	Audience    Audience
	ScheduledAt *time.Time
	ExpiresAt   *time.Time
}

// Template is reusable announcement content. The body may contain
// {{placeholder}} markers that DraftFromTemplate fills before validation.
type Template struct {
	ID        string
	Name      string
	Body      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Preview is the exact delivery text plus the resolved audience display.
type Preview struct {
	Text       string
	Length     int
	Audience   string
	Recipients int
}

// ContentHash is the stable identity of delivered content. It hashes the
// rendered delivery text, not the raw body, so escaping cannot change the
// identity without changing the hash.
func ContentHash(rendered Rendered) string {
	sum := sha256.Sum256([]byte(rendered.Text))
	return hex.EncodeToString(sum[:])
}

// NewID returns a stable random identifier for an announcement or template.
func NewID() string {
	return rand.Text()
}

var placeholderPattern = regexp.MustCompile(`\{\{([a-z0-9_]+)\}\}`)
var malformedPlaceholder = regexp.MustCompile(`\{\{|\}\}`)

// fillTemplate substitutes {{key}} placeholders with provided values. Every
// placeholder must be supplied; unknown values are ignored. The result is then
// validated by the renderer, so template content obeys the same restricted
// formatting rules as directly authored content.
func fillTemplate(renderer Renderer, body string, values map[string]string) (string, error) {
	missing := ""
	filled := placeholderPattern.ReplaceAllStringFunc(body, func(match string) string {
		key := placeholderPattern.FindStringSubmatch(match)[1]
		value, ok := values[key]
		if !ok {
			if missing == "" {
				missing = key
			}
			return match
		}
		return value
	})
	if missing != "" {
		return "", &apperr.ValidationError{Field: "template", Err: fmt.Errorf("value for %s is required", missing)}
	}
	if malformedPlaceholder.MatchString(filled) {
		return "", &apperr.ValidationError{Field: "template", Err: fmt.Errorf("malformed placeholder")}
	}
	if _, err := renderer.Render(filled); err != nil {
		return "", err
	}
	return filled, nil
}

// Validate checks the required announcement fields and restricted formatting.
// It returns the rendered form so callers can hash the delivered text without
// rendering twice.
func (s *Service) validateDraft(draft Draft) (Rendered, error) {
	if !draft.Priority.Valid() {
		return Rendered{}, &apperr.ValidationError{Field: "priority", Err: fmt.Errorf("priority must be normal or emergency")}
	}
	if err := draft.Audience.Validate(); err != nil {
		return Rendered{}, err
	}
	rendered, err := s.renderer.Render(draft.Body)
	if err != nil {
		return Rendered{}, err
	}
	if draft.ScheduledAt != nil && draft.ExpiresAt != nil && !draft.ExpiresAt.After(*draft.ScheduledAt) {
		return Rendered{}, &apperr.ValidationError{Field: "expires_at", Err: fmt.Errorf("must be after the scheduled time")}
	}
	return rendered, nil
}

// validateTemplate checks the required template fields and formatting.
func (s *Service) validateTemplate(name, body string) (string, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", "", &apperr.ValidationError{Field: "name", Err: fmt.Errorf("name is required")}
	}
	sample := placeholderPattern.ReplaceAllString(body, "https://example.com/placeholder")
	if malformedPlaceholder.MatchString(placeholderPattern.ReplaceAllString(body, "")) {
		return "", "", &apperr.ValidationError{Field: "template", Err: fmt.Errorf("malformed placeholder")}
	}
	if _, err := s.renderer.Render(sample); err != nil {
		return "", "", err
	}
	return name, body, nil
}
