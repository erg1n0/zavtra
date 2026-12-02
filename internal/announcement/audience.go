package announcement

import (
	"fmt"
	"strings"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
)

// AudienceKind names the selector granularity of an announcement audience.
type AudienceKind string

// Supported audience granularities. An audience always selects active users;
// the selector only narrows which active profiles match.
const (
	AudienceAll      AudienceKind = "all"
	AudienceRegion   AudienceKind = "region"
	AudienceOperator AudienceKind = "operator"
	AudienceQueue    AudienceKind = "queue"
)

// Audience is a target selector. Region, Operator, and Queue are only used by
// the kind that needs them. Queue identities are source-specific, so a queue
// selector always carries its region and operator.
type Audience struct {
	Kind     AudienceKind
	Region   string
	Operator string
	Queue    string
}

// AllUsers targets every active user.
func AllUsers() Audience { return Audience{Kind: AudienceAll} }

// ParseAudience parses the console selector syntax:
// "all", "region:<region>", "operator:<region>:<operator>", and
// "queue:<region>:<operator>:<queue>".
func ParseAudience(value string) (Audience, error) {
	parts := strings.Split(value, ":")
	switch AudienceKind(parts[0]) {
	case AudienceAll:
		if len(parts) != 1 {
			return Audience{}, invalidAudience("all does not take selectors")
		}
		return AllUsers(), nil
	case AudienceRegion:
		if len(parts) != 2 || parts[1] == "" {
			return Audience{}, invalidAudience("region audience requires a region")
		}
		return Audience{Kind: AudienceRegion, Region: parts[1]}, nil
	case AudienceOperator:
		if len(parts) != 3 || parts[1] == "" || parts[2] == "" {
			return Audience{}, invalidAudience("operator audience requires a region and an operator")
		}
		return Audience{Kind: AudienceOperator, Region: parts[1], Operator: parts[2]}, nil
	case AudienceQueue:
		if len(parts) != 4 || parts[1] == "" || parts[2] == "" || parts[3] == "" {
			return Audience{}, invalidAudience("queue audience requires a region, an operator, and a queue")
		}
		return Audience{Kind: AudienceQueue, Region: parts[1], Operator: parts[2], Queue: parts[3]}, nil
	default:
		return Audience{}, invalidAudience("unknown audience selector")
	}
}

// String renders the canonical console selector syntax.
func (a Audience) String() string {
	switch a.Kind {
	case AudienceRegion:
		return "region:" + a.Region
	case AudienceOperator:
		return "operator:" + a.Region + ":" + a.Operator
	case AudienceQueue:
		return "queue:" + a.Region + ":" + a.Operator + ":" + a.Queue
	default:
		return "all"
	}
}

// Validate reports whether the selector is complete and well-formed.
func (a Audience) Validate() error {
	switch a.Kind {
	case AudienceAll:
		if a.Region != "" || a.Operator != "" || a.Queue != "" {
			return invalidAudience("all does not take selectors")
		}
		return nil
	case AudienceRegion:
		if a.Region == "" || a.Operator != "" || a.Queue != "" {
			return invalidAudience("region audience requires only a region")
		}
		return nil
	case AudienceOperator:
		if a.Region == "" || a.Operator == "" || a.Queue != "" {
			return invalidAudience("operator audience requires a region and an operator")
		}
		return nil
	case AudienceQueue:
		if a.Region == "" || a.Operator == "" || a.Queue == "" {
			return invalidAudience("queue audience requires a region, an operator, and a queue")
		}
		return nil
	default:
		return invalidAudience("audience is required")
	}
}

// Member is one user/profile pair considered for an audience. The directory
// returns every active profile candidate; the announcement service applies the
// selector and eligibility rules so dispatch-time resolution is observable and
// cannot silently include a deleted or blocked user.
type Member struct {
	UserID            identity.UserID
	Region            string
	Operator          string
	Queue             string
	Active            bool
	Blocked           bool
	DeletionRequested bool
}

// Eligible reports whether the member may receive an announcement. Deleted,
// blocked, and inactive profiles are excluded at dispatch time.
func (m Member) Eligible() bool {
	return m.UserID.Valid() && m.Active && !m.Blocked && !m.DeletionRequested
}

// matches reports whether the member's active profile falls inside the
// selector. Kind validity is guaranteed by Audience.Validate.
func (m Member) matches(a Audience) bool {
	switch a.Kind {
	case AudienceAll:
		return true
	case AudienceRegion:
		return m.Region == a.Region
	case AudienceOperator:
		return m.Region == a.Region && m.Operator == a.Operator
	case AudienceQueue:
		return m.Region == a.Region && m.Operator == a.Operator && m.Queue == a.Queue
	default:
		return false
	}
}

// selectMembers returns the distinct eligible user identifiers matching the
// audience, in the order the directory reported them.
func selectMembers(members []Member, audience Audience) []identity.UserID {
	seen := make(map[identity.UserID]bool, len(members))
	selected := make([]identity.UserID, 0, len(members))
	for _, member := range members {
		if !member.Eligible() || !member.matches(audience) || seen[member.UserID] {
			continue
		}
		seen[member.UserID] = true
		selected = append(selected, member.UserID)
	}
	return selected
}

func invalidAudience(message string) error {
	return &apperr.ValidationError{Field: "audience", Err: fmt.Errorf("%s", message)}
}
