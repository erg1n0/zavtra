package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// FrozenIntent contains the existing outbox rows for one ordered message part.
// Times are UTC RFC3339 strings, matching the outbox representation. ProfileID
// is empty for a NULL profile. Payload is the outbox's encoded JSON payload.
type FrozenIntent struct {
	IntentID, DeliveryID                        string
	UserID, ChatID                              int64
	SourceID, SemanticSubject, ProvenanceOrigin string
	SourceEpoch                                 int64
	ProfileID, Kind, Payload, PayloadHash       string
	NotBefore, ExpiresAt, CreatedAt             string
	// State defaults to pending for direct planned insertion. Frozen-set state
	// is decided transactionally by the set callback instead.
	State, BlockingIntentID string
	// PlannedFacts, when non-nil, is persisted only for a newly inserted part.
	PlannedFacts *PlannedFacts
}

// ErrIncompleteFrozenIntents indicates that previously committed rows for a
// group no longer form a complete set. Callers must not recreate missing parts.
var ErrIncompleteFrozenIntents = errors.New("incomplete frozen intent set")

// LoadFrozenIntents returns the committed frozen group without rendering new
// candidates. found is false for an absent group; an incomplete group returns
// ErrIncompleteFrozenIntents. As with insertion, deleting every intent removes
// all evidence of the group. Returned parts are ordered by their stored index.
func LoadFrozenIntents(ctx context.Context, db *sql.DB, groupKey string) ([]FrozenIntent, bool, error) {
	if groupKey == "" {
		return nil, false, errors.New("frozen intents: empty group")
	}
	prefix := "frozen:" + hex.EncodeToString([]byte(groupKey)) + ":"
	rows, err := db.QueryContext(ctx, `SELECT i.dedup_key,i.id,d.id,i.user_id,d.chat_id,COALESCE(i.profile_id,''),i.kind,i.payload,i.payload_hash,i.not_before,i.expires_at,i.created_at,i.source_id,i.source_epoch,COALESCE(i.semantic_subject,''),i.provenance_origin
FROM intents i LEFT JOIN deliveries d ON d.intent_id=i.id WHERE i.dedup_key >= ? AND i.dedup_key < ? ORDER BY i.dedup_key`, prefix, prefix+"~")
	if err != nil {
		return nil, false, fmt.Errorf("read frozen intents: %w", err)
	}
	defer rows.Close()
	var result []FrozenIntent
	count := 0
	for rows.Next() {
		var key string
		var part FrozenIntent
		var deliveryID sql.NullString
		var chatID sql.NullInt64
		if err := rows.Scan(&key, &part.IntentID, &deliveryID, &part.UserID, &chatID, &part.ProfileID, &part.Kind, &part.Payload, &part.PayloadHash, &part.NotBefore, &part.ExpiresAt, &part.CreatedAt, &part.SourceID, &part.SourceEpoch, &part.SemanticSubject, &part.ProvenanceOrigin); err != nil {
			return nil, false, fmt.Errorf("scan frozen intent: %w", err)
		}
		var total, index int
		if _, err := fmt.Sscanf(key[len(prefix):], "%d:%d", &total, &index); err != nil || total < 1 || index != len(result) || (count != 0 && count != total) || !deliveryID.Valid || !chatID.Valid || key != fmt.Sprintf("%s%010d:%010d", prefix, total, index) {
			return nil, false, ErrIncompleteFrozenIntents
		}
		count = total
		part.DeliveryID, part.ChatID = deliveryID.String, chatID.Int64
		result = append(result, part)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterate frozen intents: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, false, fmt.Errorf("close frozen intents: %w", err)
	}
	if len(result) == 0 {
		return nil, false, nil
	}
	if len(result) != count {
		return nil, false, ErrIncompleteFrozenIntents
	}
	return result, true, nil
}

// InsertFrozenIntents atomically inserts a nonempty ordered set of pending
// intents and deliveries, or returns the already committed complete set and
// duplicate=true. groupKey must uniquely and deterministically identify the
// recipient and boundary, and must be exclusively reserved for this API.
// Later candidates never alter a committed set, even if their lengths or content
// differ. Deletion of any part makes the set incomplete and returns an error;
// deleting every part removes the only evidence of the set. The caller must
// account for retention and cascade deletion when choosing group identity.
//
// guard, if non-nil, runs in the insertion transaction only for a new set,
// immediately before insertion; it must not perform external I/O. Its error
// aborts the transaction. Concurrent writers may receive a database lock error
// and should retry the whole operation. Claims see rows only after commit.
func InsertFrozenIntents(ctx context.Context, db *sql.DB, groupKey string, parts []FrozenIntent, guard func(context.Context, *sql.Tx) error) ([]FrozenIntent, bool, error) {
	r, err := InsertFrozenIntentsDecided(ctx, db, groupKey, parts, nil, guard)
	return r.Parts, r.Duplicate, err
}

type FrozenSetState struct {
	State            string
	BlockingIntentID string
	Suppress         bool
}

type FrozenInsertResult struct {
	Parts      []FrozenIntent
	Duplicate  bool
	Suppressed bool
}

// InsertFrozenIntentsDecided decides and guards on the insertion transaction.
// Callbacks run only for new sets and must not perform external I/O.
func InsertFrozenIntentsDecided(ctx context.Context, db *sql.DB, groupKey string, parts []FrozenIntent, decide func(context.Context, *sql.Tx) (FrozenSetState, error), guard func(context.Context, *sql.Tx) error) (FrozenInsertResult, error) {
	var r FrozenInsertResult
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		r, err = insertFrozenIntentsTx(ctx, tx, groupKey, parts, decide, guard)
		return err
	})
	if err != nil {
		return FrozenInsertResult{}, err
	}
	return r, nil
}

// InsertFrozenIntentsTx leaves commit and rollback to the caller. An error
// requires rollback: a partially inserted set must never be committed.
func InsertFrozenIntentsTx(ctx context.Context, tx *sql.Tx, groupKey string, parts []FrozenIntent, guard func(context.Context, *sql.Tx) error) ([]FrozenIntent, bool, error) {
	r, err := insertFrozenIntentsTx(ctx, tx, groupKey, parts, nil, guard)
	return r.Parts, r.Duplicate, err
}

func insertFrozenIntentsTx(ctx context.Context, tx *sql.Tx, groupKey string, parts []FrozenIntent, decide func(context.Context, *sql.Tx) (FrozenSetState, error), guard func(context.Context, *sql.Tx) error) (FrozenInsertResult, error) {
	if groupKey == "" || len(parts) == 0 {
		return FrozenInsertResult{}, errors.New("frozen intents: empty group or set")
	}
	prefix := "frozen:" + hex.EncodeToString([]byte(groupKey)) + ":"
	var result []FrozenIntent
	duplicate, suppressed := false, false
	err := func() error {
		rows, err := tx.QueryContext(ctx, `SELECT i.dedup_key,i.id,d.id,i.user_id,d.chat_id,COALESCE(i.profile_id,''),i.kind,i.payload,i.payload_hash,i.not_before,i.expires_at,i.created_at,i.source_id,i.source_epoch,COALESCE(i.semantic_subject,''),i.provenance_origin
FROM intents i LEFT JOIN deliveries d ON d.intent_id=i.id WHERE i.dedup_key >= ? AND i.dedup_key < ? ORDER BY i.dedup_key`, prefix, prefix+"~")
		if err != nil {
			return fmt.Errorf("read frozen intents: %w", err)
		}
		count := 0
		for rows.Next() {
			var key string
			var part FrozenIntent
			var deliveryID sql.NullString
			var chatID sql.NullInt64
			if err := rows.Scan(&key, &part.IntentID, &deliveryID, &part.UserID, &chatID, &part.ProfileID, &part.Kind, &part.Payload, &part.PayloadHash, &part.NotBefore, &part.ExpiresAt, &part.CreatedAt, &part.SourceID, &part.SourceEpoch, &part.SemanticSubject, &part.ProvenanceOrigin); err != nil {
				rows.Close()
				return fmt.Errorf("scan frozen intent: %w", err)
			}
			var total, index int
			if _, err := fmt.Sscanf(key[len(prefix):], "%d:%d", &total, &index); err != nil || total < 1 || index != len(result) || (count != 0 && count != total) || !deliveryID.Valid || !chatID.Valid || key != fmt.Sprintf("%s%010d:%010d", prefix, total, index) {
				rows.Close()
				return ErrIncompleteFrozenIntents
			}
			count = total
			part.DeliveryID, part.ChatID = deliveryID.String, chatID.Int64
			result = append(result, part)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate frozen intents: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("close frozen intents: %w", err)
		}
		if len(result) != 0 {
			if len(result) != count {
				return ErrIncompleteFrozenIntents
			}
			duplicate = true
			return nil
		}
		if strings.HasPrefix(groupKey, "tompub-group|") {
			legacy := "tompub|" + strings.TrimPrefix(groupKey, "tompub-group|")
			var reserved int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM intents WHERE dedup_key=? AND state IN ('pending','processing','sending','held','sent','uncertain')`, legacy).Scan(&reserved); err != nil {
				return fmt.Errorf("read legacy frozen identity: %w", err)
			}
			if reserved != 0 {
				duplicate = true
				return nil
			}
		}
		state := FrozenSetState{State: "pending"}
		if decide != nil {
			var err error
			state, err = decide(ctx, tx)
			if err != nil {
				return fmt.Errorf("decide frozen intents: %w", err)
			}
			if state.Suppress {
				suppressed = true
				return nil
			}
		}
		if state.State != "pending" && state.State != "held" || state.State == "held" && state.BlockingIntentID == "" || state.State == "pending" && state.BlockingIntentID != "" {
			return errors.New("frozen intents: invalid set state")
		}
		var blocker any
		if state.BlockingIntentID != "" {
			blocker = state.BlockingIntentID
		}
		if guard != nil {
			if err := guard(ctx, tx); err != nil {
				return fmt.Errorf("guard frozen intents: %w", err)
			}
		}
		for index, part := range parts {
			key := fmt.Sprintf("%s%010d:%010d", prefix, len(parts), index)
			if part.PlannedFacts != nil {
				part.State, part.BlockingIntentID = state.State, state.BlockingIntentID
				if _, err := InsertPlannedIntentTx(ctx, tx, key, part, *part.PlannedFacts); err != nil {
					return fmt.Errorf("insert frozen planned intent: %w", err)
				}
				continue
			}
			var profile, subject any
			if part.ProfileID != "" {
				profile = part.ProfileID
			}
			if part.SemanticSubject != "" {
				subject = part.SemanticSubject
			}
			origin := part.ProvenanceOrigin
			if origin == "" {
				origin = "unknown"
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject,provenance_origin,blocking_intent_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, part.IntentID, key, part.UserID, profile, part.Kind, part.Payload, part.PayloadHash, state.State, part.NotBefore, part.ExpiresAt, part.CreatedAt, part.CreatedAt, part.SourceID, part.SourceEpoch, subject, origin, blocker); err != nil {
				return fmt.Errorf("insert frozen intent: %w", Translate(err))
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES (?,?,?,?,'pending',?,?)`, part.DeliveryID, part.IntentID, part.UserID, part.ChatID, part.CreatedAt, part.CreatedAt); err != nil {
				return fmt.Errorf("insert frozen delivery: %w", Translate(err))
			}
		}
		result = parts
		return nil
	}()
	if err != nil {
		return FrozenInsertResult{}, err
	}
	return FrozenInsertResult{Parts: result, Duplicate: duplicate, Suppressed: suppressed}, nil
}

// FrozenGroupOfKey recognizes canonical fixed-width frozen part keys.
func FrozenGroupOfKey(key string) (string, bool) {
	fields := strings.Split(key, ":")
	if len(fields) != 4 || fields[0] != "frozen" || len(fields[2]) != 10 || len(fields[3]) != 10 {
		return "", false
	}
	group, err := hex.DecodeString(fields[1])
	if err != nil || len(group) == 0 || hex.EncodeToString(group) != fields[1] {
		return "", false
	}
	total, err := strconv.ParseUint(fields[2], 10, 64)
	if err != nil || total == 0 {
		return "", false
	}
	index, err := strconv.ParseUint(fields[3], 10, 64)
	if err != nil || index >= total || fmt.Sprintf("%010d:%010d", total, index) != fields[2]+":"+fields[3] {
		return "", false
	}
	return string(group), true
}
