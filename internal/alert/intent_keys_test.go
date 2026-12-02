package alert

import (
	"strconv"
	"testing"
	"time"
)

// The active source publishes one schedule per operator, so a new-source
// intent key must be qualified by both source and operator. Without the
// operator, equal interval ids across the two Dnipro pages could share an
// identity.
func TestIntentKeysQualifyMiyinvertorBySourceAndOperator(t *testing.T) {
	profile := Profile{ID: "profile-1", Source: "miyinvertor", Operator: "dnem"}
	when := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"prewarning", prewarningKey(profile, "iv-1"), "pw|profile-1|miyinvertor|dnem|iv-1"},
		{"late warning", lateWarningKey(profile, "iv-1"), "late|profile-1|miyinvertor|dnem|iv-1"},
		{"start", startKey(profile, "iv-1"), "start|profile-1|miyinvertor|dnem|iv-1"},
		{"change", changeKey(profile, "change-1"), "chg|profile-1|miyinvertor|dnem|change-1"},
		{"cancellation", cancellationKey(profile, "iv-1"), "cancel|profile-1|miyinvertor|dnem|iv-1"},
		{"restoration", restorationKey(profile, "iv-1"), "rest|profile-1|miyinvertor|dnem|iv-1"},
		{"tomorrow publication", tomorrowPublicationKey(profile, "2026-11-25"), "tompub|profile-1|miyinvertor|dnem|2026-11-25"},
		{"tomorrow revision", tomorrowRevisionKey(profile, "2026-11-25", "digest-1"), "tomrev|profile-1|miyinvertor|dnem|2026-11-25|digest-1"},
		{"quiet prewindow", quietPrewindowKey(profile, when), "dndpre|profile-1|miyinvertor|dnem|" + strconv.FormatInt(when.Unix(), 10)},
		{"quiet postwindow", quietPostwindowKey(profile, when), "dndpost|profile-1|miyinvertor|dnem|" + strconv.FormatInt(when.Unix(), 10)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("key = %q, want %q", tc.got, tc.want)
			}
		})
	}
}

// Ranok keys are frozen at the pre-switch format. Accepted and uncertain Ranok
// history must keep its exact keys, so the builder must not gain the operator
// field for that source.
func TestIntentKeysKeepRanokFormat(t *testing.T) {
	profile := Profile{ID: "profile-1", Source: "ranok", Operator: "dnem"}
	if got, want := prewarningKey(profile, "iv-1"), "pw|profile-1|ranok|iv-1"; got != want {
		t.Fatalf("ranok prewarning key = %q, want %q", got, want)
	}
	if got, want := changeKey(profile, "change-1"), "chg|profile-1|ranok|change-1"; got != want {
		t.Fatalf("ranok change key = %q, want %q", got, want)
	}
	if got, want := cancellationKey(profile, "iv-1"), "cancel|profile-1|ranok|iv-1"; got != want {
		t.Fatalf("ranok cancellation key = %q, want %q", got, want)
	}
}

// A persisted Ranok intent and a new miyinvertor intent for the same profile
// and interval must not share an identity. The Ranok keys stay at the frozen
// pre-switch format so already-persisted rows keep matching after the switch.
func TestIntentKeysDistinguishRanokFromMiyinvertorForSameInterval(t *testing.T) {
	ranok := Profile{ID: "profile-1", Source: "ranok", Operator: "dnem"}
	miyinvertor := Profile{ID: "profile-1", Source: "miyinvertor", Operator: "dnem"}
	cases := []struct {
		name                     string
		ranokKey, miyinvertorKey string
		persistedRanokKey        string
	}{
		{"prewarning", prewarningKey(ranok, "iv-1"), prewarningKey(miyinvertor, "iv-1"), "pw|profile-1|ranok|iv-1"},
		{"late warning", lateWarningKey(ranok, "iv-1"), lateWarningKey(miyinvertor, "iv-1"), "late|profile-1|ranok|iv-1"},
		{"start", startKey(ranok, "iv-1"), startKey(miyinvertor, "iv-1"), "start|profile-1|ranok|iv-1"},
		{"cancellation", cancellationKey(ranok, "iv-1"), cancellationKey(miyinvertor, "iv-1"), "cancel|profile-1|ranok|iv-1"},
		{"restoration", restorationKey(ranok, "iv-1"), restorationKey(miyinvertor, "iv-1"), "rest|profile-1|ranok|iv-1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.ranokKey == tc.miyinvertorKey {
				t.Fatalf("ranok and miyinvertor share key %q", tc.ranokKey)
			}
			if tc.ranokKey != tc.persistedRanokKey {
				t.Fatalf("ranok key = %q, want frozen persisted %q", tc.ranokKey, tc.persistedRanokKey)
			}
		})
	}
}

// The two operators of one source must never share a key for the same event.
func TestIntentKeysDistinguishOperatorsForOneSource(t *testing.T) {
	dnem := Profile{ID: "profile-1", Source: "miyinvertor", Operator: "dnem"}
	tsek := Profile{ID: "profile-1", Source: "miyinvertor", Operator: "tsek"}
	if dnemKey, tsekKey := prewarningKey(dnem, "iv-1"), prewarningKey(tsek, "iv-1"); dnemKey == tsekKey {
		t.Fatalf("operators share a prewarning key %q", dnemKey)
	}
	if dnemKey, tsekKey := changeKey(dnem, "change-1"), changeKey(tsek, "change-1"); dnemKey == tsekKey {
		t.Fatalf("operators share a change key %q", dnemKey)
	}
}
