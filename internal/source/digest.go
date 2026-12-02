package source

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"

	"energy-mk/internal/schedule/model"
)

// CanonicalDigest returns the stable content digest for one queue and literal
// date label publication. Interval ordering is ignored, because reordering is
// not new data, while interval certainty is included, so a certainty-only
// change produces a new digest.
func CanonicalDigest(queue model.QueueKey, dateLabel string, state model.PublicationState, intervals []model.Interval) string {
	canonical := make([]model.Interval, len(intervals))
	copy(canonical, intervals)
	sort.Slice(canonical, func(i, j int) bool {
		if !canonical[i].Start.Equal(canonical[j].Start) {
			return canonical[i].Start.Before(canonical[j].Start)
		}
		if !canonical[i].End.Equal(canonical[j].End) {
			return canonical[i].End.Before(canonical[j].End)
		}
		return canonical[i].Certainty < canonical[j].Certainty
	})

	hasher := sha256.New()
	writeField(hasher, "queue", string(queue))
	writeField(hasher, "date", dateLabel)
	writeField(hasher, "state", string(state))
	for _, interval := range canonical {
		writeField(hasher, "start", interval.Start.UTC().Format(time.RFC3339Nano))
		writeField(hasher, "end", interval.End.UTC().Format(time.RFC3339Nano))
		writeField(hasher, "certainty", string(interval.Certainty))
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func writeField(hasher interface{ Write([]byte) (int, error) }, name, value string) {
	fmt.Fprintf(hasher, "%s=%d:%s\n", name, len(value), value)
}
