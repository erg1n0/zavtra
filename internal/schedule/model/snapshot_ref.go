package model

// SnapshotRef is the comparable identity of the snapshot that supplied a
// displayed schedule value. It carries the snapshot ID, its literal date
// label, and the complete provenance so two distinct snapshots that happen to
// share a publication time are still distinguishable. The zero value means the
// supplying snapshot is unknown.
type SnapshotRef struct {
	ID         string
	DateLabel  string
	Provenance Provenance
}

// Ref builds the snapshot's identity for presentation provenance. Every field
// is copied, so equality compares the whole identity rather than a timestamp.
func (s Snapshot) Ref() SnapshotRef {
	return SnapshotRef{ID: s.ID, DateLabel: s.DateLabel, Provenance: s.Provenance}
}
