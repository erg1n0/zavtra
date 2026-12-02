package profile_test

import (
	"context"
	"reflect"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
)

// intentInvalidationCall records the exact user and reason a profile change
// passed to the alert slice. No intent is created or replayed by this fake:
// the profile package only owns invalidation, never delivery.
type intentInvalidationCall struct {
	userID identity.UserID
	reason string
}

type recordingInvalidator struct{ calls []intentInvalidationCall }

func (r *recordingInvalidator) Invalidate(_ context.Context, userID identity.UserID, reason string) error {
	r.calls = append(r.calls, intentInvalidationCall{userID: userID, reason: reason})
	return nil
}

func (r *recordingInvalidator) InvalidateProfile(_ context.Context, userID identity.UserID, _ string, reason string) error {
	r.calls = append(r.calls, intentInvalidationCall{userID: userID, reason: reason})
	return nil
}

func TestInteractiveInvalidationUsesExactDocumentedReasons(t *testing.T) {
	rec := &recordingInvalidator{}
	service, _ := newService(t, profile.Options{Source: "ranok", Intents: rec})
	configured(t, service, "1.1")
	rec.calls = nil

	// Only an actual lead change invalidates, and only with lead_change.
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: profile.DefaultLeadMinutes})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 30})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 30})

	// Staging region and operator writes the durable draft, not the profile.
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"})

	// Committing a different queue changes the active scope; repeating it is absolute.
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.2"})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.2"})

	// Quiet changes invalidate boundary work; silence cancels its profile's
	// backlog. Emergency bypass does not invalidate.
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatalf("parse quiet hours: %v", err)
	}
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQuiet, QuietHours: &window})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home, Silent: true})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveEmergency, Emergency: true})

	want := []intentInvalidationCall{
		{userID: identity.UserID(interactiveUserID), reason: "lead_change"},
		{userID: identity.UserID(interactiveUserID), reason: "scope_change"},
		{userID: identity.UserID(interactiveUserID), reason: "quiet_change"},
		{userID: identity.UserID(interactiveUserID), reason: "silence"},
	}
	if !reflect.DeepEqual(rec.calls, want) {
		t.Fatalf("invalidation calls = %+v, want %+v", rec.calls, want)
	}
}

func TestRejectedInteractiveChangesPreserveIntentsAndProfile(t *testing.T) {
	stageDniproDnem := func(t *testing.T, service *profile.Service) {
		t.Helper()
		interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
		interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"})
	}

	cases := []struct {
		name   string
		setup  func(*testing.T, *profile.Service)
		change profile.InteractiveChange
		field  string
	}{
		{"lead below range", nil, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 0}, "lead_minutes"},
		{"lead above range", nil, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 121}, "lead_minutes"},
		{"disabled region", nil, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "odesa"}, "region"},
		{"unknown region", nil, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "nowhere"}, "region"},
		{"operator outside active region", nil, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"}, "operator"},
		{"unmapped queue for active scope", nil, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "9.9"}, "queue"},
		{"unmapped queue while staging", stageDniproDnem, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "9.9"}, "queue"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordingInvalidator{}
			service, db := newService(t, profile.Options{Source: "ranok", Intents: rec})
			configured(t, service, "1.1")
			if tc.setup != nil {
				tc.setup(t, service)
			}
			rec.calls = nil
			before := interactiveSnapshotOf(t, service, db)

			_, err := service.ApplyInteractive(context.Background(), interactiveUserID, tc.change)
			interactiveRequireValidation(t, err, tc.field, nil)

			after := interactiveSnapshotOf(t, service, db)
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("rejected %s changed durable profile/menu state:\nbefore: %+v\nafter:  %+v", tc.change.Kind, before, after)
			}
			if len(rec.calls) != 0 {
				t.Fatalf("rejected %s invalidated pending intents: %+v", tc.change.Kind, rec.calls)
			}
		})
	}
}
