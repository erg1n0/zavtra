package alert

import (
	"encoding/json"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
)

// EventSubject returns the source-neutral identity of one alert event. Interval
// alerts use the normalized scope and bounds; tomorrow and digest work use the
// normalized scope and date label. Adapter interval ids are deliberately not
// part of the subject, so the same interval from two adapters maps to one
// subject even when their id formats differ.
func EventSubject(kind Kind, payload Payload) (string, error) {
	if kind == KindEmergencyWarning {
		if payload.Region == "" || payload.Operator == "" || payload.EmergencyEpisode == "" {
			return "", fmt.Errorf("incomplete emergency scope for kind %s", kind)
		}
		return encodeSubject([]string{string(payload.Region), string(payload.Operator), payload.EmergencyEpisode}), nil
	}
	if payload.Region == "" || payload.Operator == "" || payload.Queue == "" || payload.DateLabel == "" {
		return "", fmt.Errorf("incomplete scope for kind %s", kind)
	}
	fields := []string{string(payload.Region), string(payload.Operator), string(payload.Queue), payload.DateLabel}
	switch kind {
	case KindDigest, KindTomorrowPublication, KindTomorrowRevision:
		return encodeSubject(fields), nil
	case KindQuietPrewindow, KindQuietPostwindow:
		if payload.QuietWindowStart.IsZero() || payload.QuietWindowEnd.IsZero() {
			return "", fmt.Errorf("incomplete quiet window for kind %s", kind)
		}
		fields = append(fields, formatSubjectTime(payload.QuietWindowStart), formatSubjectTime(payload.QuietWindowEnd))
		return encodeSubject(fields), nil
	}
	if payload.Primary != nil {
		fields = append(fields, formatSubjectTime(payload.Primary.Start), formatSubjectTime(payload.Primary.End))
	}
	return encodeSubject(fields), nil
}

func encodeSubject(fields []string) string {
	encoded, err := json.Marshal(fields)
	if err != nil {
		return ""
	}
	return string(encoded)
}

func formatSubjectTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// snapshotSource returns the newest snapshot's source, used when no active
// source is configured explicitly.
func snapshotSource(snapshots []model.Snapshot) model.SourceID {
	var source model.SourceID
	var newest time.Time
	for _, snapshot := range snapshots {
		if source == "" || snapshot.Provenance.FetchedAt.After(newest) {
			source = snapshot.Source
			newest = snapshot.Provenance.FetchedAt
		}
	}
	return source
}

// filterSnapshots keeps the snapshots of source within the profile's own
// region and operator. A resolution never merges snapshots from two
// publication sources, and a schedule revision is meaningful only within one
// ingestion scope: a newer page from another operator is not a later revision
// of this profile's schedule, and a suspended scope's first usable publication
// must never be diffed against it.
//
// The caller's slice may be shared across profiles or evaluations, so it is
// never compacted in place: a copy is allocated when something has to be
// filtered out, and an input that already matches is returned unchanged.
func filterSnapshots(snapshots []model.Snapshot, source model.SourceID, region model.RegionID, operator model.OperatorID) []model.Snapshot {
	if source == "" && region == "" && operator == "" {
		return snapshots
	}
	var out []model.Snapshot
	for i, snapshot := range snapshots {
		if snapshotInScope(snapshot, source, region, operator) {
			if out != nil {
				out = append(out, snapshot)
			}
			continue
		}
		if out == nil {
			out = make([]model.Snapshot, i, len(snapshots))
			copy(out, snapshots[:i])
		}
	}
	if out == nil {
		return snapshots
	}
	return out
}

func snapshotInScope(snapshot model.Snapshot, source model.SourceID, region model.RegionID, operator model.OperatorID) bool {
	if source != "" && snapshot.Source != source {
		return false
	}
	if region != "" && snapshot.Region != region {
		return false
	}
	return operator == "" || snapshot.Operator == operator
}
