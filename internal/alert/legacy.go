package alert

import "strings"

// legacyAttributionPrefix is the exact trailing phrase older alert renders
// appended for schedule-derived kinds. Pending intents persisted by that
// release still carry it in intents.payload.text.
const legacyAttributionPrefix = " Джерело розкладу: "

// legacyAttributionKinds is the explicit allowlist of kinds whose historical
// renderer appended the attribution suffix. Announcements and future kinds are
// never normalized.
var legacyAttributionKinds = map[Kind]bool{
	KindPrewarning:          true,
	KindLateWarning:         true,
	KindStart:               true,
	KindChange:              true,
	KindCancellation:        true,
	KindRestoration:         true,
	KindTomorrowPublication: true,
	KindTomorrowRevision:    true,
	KindQuietPrewindow:      true,
	KindQuietPostwindow:     true,
	KindResumeSummary:       true,
}

// StripLegacyAttribution removes the historical trailing source attribution
// from a queued alert body. It is idempotent: text without that exact suffix is
// returned unchanged, including announcements, unknown kinds, literal mentions
// elsewhere, and unexpected shapes. It never rejects text and never logs it.
func StripLegacyAttribution(kind Kind, text string) string {
	if !legacyAttributionKinds[kind] {
		return text
	}
	index := strings.LastIndex(text, legacyAttributionPrefix)
	if index < 0 {
		return text
	}
	suffix := text[index+len(legacyAttributionPrefix):]
	if !strings.HasSuffix(suffix, ".") {
		return text
	}
	token := strings.TrimSuffix(suffix, ".")
	if token == "" || strings.ContainsAny(token, " .\n\t") {
		return text
	}
	return text[:index]
}
