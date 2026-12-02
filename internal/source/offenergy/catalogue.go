package offenergy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

func parseCatalogue(raw json.RawMessage, fetchErr string, kind CatalogueKind, fetchedAt time.Time) Catalogue {
	catalogue := Catalogue{Kind: kind, FetchedAt: fetchedAt.UTC()}
	if len(raw) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		if fetchErr != "" {
			catalogue.Problem = "endpoint unavailable: " + fetchErr
		} else {
			catalogue.Problem = "endpoint unavailable"
		}
		return catalogue
	}
	var wire []wireQueue
	if err := json.Unmarshal(raw, &wire); err != nil {
		catalogue.Problem = "malformed catalogue: " + err.Error()
		return catalogue
	}
	rows := make([]QueueRow, 0, len(wire))
	names := make(map[string]bool, len(wire))
	for index, row := range wire {
		if row.ID <= 0 {
			catalogue.Problem = fmt.Sprintf("row %d has no positive id", index)
			return catalogue
		}
		if row.Name == "" {
			catalogue.Problem = fmt.Sprintf("row %d has no name", index)
			return catalogue
		}
		if err := requireExactNumber(row.TypeID, int(kind)); err != nil {
			catalogue.Problem = fmt.Sprintf("row %q: %v", row.Name, err)
			return catalogue
		}
		enabled, err := parseEnabled(row.Enabled)
		if err != nil {
			catalogue.Problem = fmt.Sprintf("row %q: %v", row.Name, err)
			return catalogue
		}
		if names[row.Name] {
			catalogue.Problem = fmt.Sprintf("duplicate name %q", row.Name)
			return catalogue
		}
		names[row.Name] = true
		rows = append(rows, QueueRow{ID: row.ID, Name: row.Name, Enabled: enabled})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	catalogue.Valid = true
	catalogue.Rows = rows
	catalogue.Digest = CatalogueDigest(kind, rows)
	catalogue.FirstObservedAt = fetchedAt.UTC()
	return catalogue
}

// parseEnabled accepts only the exact JSON numeric values 1 (active) and 0
// (clear). A quoted, fractional, null, or absent value is unclassified
// evidence and fails closed.
func parseEnabled(raw json.RawMessage) (bool, error) {
	switch string(bytes.TrimSpace(raw)) {
	case "1":
		return true, nil
	case "0":
		return false, nil
	default:
		return false, fmt.Errorf("unclassified enabled value %s", raw)
	}
}

// CatalogueDigest returns the canonical digest over catalogue kind,
// payload-local name, and exact enabled value. Numeric ids and ordering are not
// identities and are excluded.
func CatalogueDigest(kind CatalogueKind, rows []QueueRow) string {
	sorted := make([]QueueRow, len(rows))
	copy(sorted, rows)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	hasher := sha256.New()
	writeField(hasher, "kind", kind.Label())
	writeField(hasher, "rows", fmt.Sprint(len(sorted)))
	for _, row := range sorted {
		writeField(hasher, "name", row.Name)
		enabled := "clear"
		if row.Enabled {
			enabled = "active"
		}
		writeField(hasher, "enabled", enabled)
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func writeField(hasher interface{ Write([]byte) (int, error) }, name, value string) {
	fmt.Fprintf(hasher, "%s=%d:%s\n", name, len(value), value)
}

// CatalogueState classifies one catalogue observation against source-local
// freshness. Invalid or stale evidence is unknown and never clears.
func CatalogueState(catalogue Catalogue, freshness Freshness) EvidenceState {
	if !catalogue.Valid {
		return EvidenceUnknown
	}
	if freshness.CatalogueStale(catalogue) {
		return EvidenceUnknown
	}
	for _, row := range catalogue.Rows {
		if row.Enabled {
			return EvidenceActive
		}
	}
	return EvidenceClear
}

// EvaluateEvidence combines the two catalogues. One active row in a fresh,
// valid catalogue is enough for active evidence; clear requires both
// catalogues fresh, valid, and fully inactive. Any other combination is
// unknown and fails closed.
func EvaluateEvidence(gav, sgav Catalogue, freshness Freshness) EmergencyEvidence {
	evidence := EmergencyEvidence{
		GAVState:  CatalogueState(gav, freshness),
		SGAVState: CatalogueState(sgav, freshness),
	}
	switch {
	case evidence.GAVState == EvidenceActive || evidence.SGAVState == EvidenceActive:
		evidence.State = EvidenceActive
	case evidence.GAVState == EvidenceClear && evidence.SGAVState == EvidenceClear:
		evidence.State = EvidenceClear
	default:
		evidence.State = EvidenceUnknown
		evidence.Reason = unknownReason(gav, sgav, evidence.GAVState, evidence.SGAVState)
		return evidence
	}
	evidence.Digest = evidenceDigest(gav, sgav)
	return evidence
}

func unknownReason(gav, sgav Catalogue, gavState, sgavState EvidenceState) string {
	switch {
	case !gav.Valid:
		return "GAV catalogue is " + gav.Problem
	case !sgav.Valid:
		return "SGAV catalogue is " + sgav.Problem
	case gavState == EvidenceUnknown:
		return "GAV catalogue is stale"
	case sgavState == EvidenceUnknown:
		return "SGAV catalogue is stale"
	default:
		return "emergency evidence is unresolved"
	}
}

func evidenceDigest(gav, sgav Catalogue) string {
	hasher := sha256.New()
	writeField(hasher, "gav", gav.Digest)
	writeField(hasher, "sgav", sgav.Digest)
	return hex.EncodeToString(hasher.Sum(nil))
}
