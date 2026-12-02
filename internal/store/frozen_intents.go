package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
)

// FrozenIntent contains the existing outbox rows for one ordered message part.
// Times are UTC RFC3339 strings, matching the outbox representation. ProfileID
// is empty for a NULL profile. Payload is the outbox's encoded JSON payload.
type FrozenIntent struct {
	IntentID, DeliveryID string
	UserID, ChatID int64
	SourceID, SemanticSubject, ProvenanceOrigin string
	SourceEpoch int64
	ProfileID, Kind, Payload, PayloadHash string
	NotBefore, ExpiresAt, CreatedAt string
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
	if groupKey == "" || len(parts) == 0 {
		return nil, false, errors.New("frozen intents: empty group or set")
	}
	prefix := "frozen:" + hex.EncodeToString([]byte(groupKey)) + ":"
	var result []FrozenIntent
	duplicate := false
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT i.dedup_key,i.id,d.id,i.user_id,d.chat_id,COALESCE(i.profile_id,''),i.kind,i.payload,i.payload_hash,i.not_before,i.expires_at,i.created_at,i.source_id,i.source_epoch,COALESCE(i.semantic_subject,''),i.provenance_origin
FROM intents i LEFT JOIN deliveries d ON d.intent_id=i.id WHERE i.dedup_key >= ? AND i.dedup_key < ? ORDER BY i.dedup_key`, prefix, prefix+"~")
		if err != nil { return fmt.Errorf("read frozen intents: %w", err) }
		count := 0
		for rows.Next() {
			var key string
			var part FrozenIntent
			var deliveryID sql.NullString
			var chatID sql.NullInt64
			if err := rows.Scan(&key, &part.IntentID, &deliveryID, &part.UserID, &chatID, &part.ProfileID, &part.Kind, &part.Payload, &part.PayloadHash, &part.NotBefore, &part.ExpiresAt, &part.CreatedAt, &part.SourceID, &part.SourceEpoch, &part.SemanticSubject, &part.ProvenanceOrigin); err != nil { rows.Close(); return fmt.Errorf("scan frozen intent: %w", err) }
			var total, index int
			if _, err := fmt.Sscanf(key[len(prefix):], "%d:%d", &total, &index); err != nil || total < 1 || index != len(result) || (count != 0 && count != total) || !deliveryID.Valid || !chatID.Valid || key != fmt.Sprintf("%s%010d:%010d", prefix, total, index) {
				rows.Close(); return ErrIncompleteFrozenIntents
			}
			count = total
			part.DeliveryID, part.ChatID = deliveryID.String, chatID.Int64
			result = append(result, part)
		}
		if err := rows.Err(); err != nil { rows.Close(); return fmt.Errorf("iterate frozen intents: %w", err) }
		if err := rows.Close(); err != nil { return fmt.Errorf("close frozen intents: %w", err) }
		if len(result) != 0 {
			if len(result) != count { return ErrIncompleteFrozenIntents }
			duplicate = true
			return nil
		}
		if guard != nil { if err := guard(ctx, tx); err != nil { return fmt.Errorf("guard frozen intents: %w", err) } }
		for index, part := range parts {
			key := fmt.Sprintf("%s%010d:%010d", prefix, len(parts), index)
			var profile, subject any
			if part.ProfileID != "" { profile = part.ProfileID }
			if part.SemanticSubject != "" { subject = part.SemanticSubject }
			origin := part.ProvenanceOrigin
			if origin == "" { origin = "unknown" }
			if _, err := tx.ExecContext(ctx, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject,provenance_origin) VALUES (?,?,?,?,?,?,?,'pending',?,?,?,?,?,?,?,?)`, part.IntentID, key, part.UserID, profile, part.Kind, part.Payload, part.PayloadHash, part.NotBefore, part.ExpiresAt, part.CreatedAt, part.CreatedAt, part.SourceID, part.SourceEpoch, subject, origin); err != nil { return fmt.Errorf("insert frozen intent: %w", Translate(err)) }
			if _, err := tx.ExecContext(ctx, `INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES (?,?,?,?,'pending',?,?)`, part.DeliveryID, part.IntentID, part.UserID, part.ChatID, part.CreatedAt, part.CreatedAt); err != nil { return fmt.Errorf("insert frozen delivery: %w", Translate(err)) }
		}
		result = parts
		return nil
	})
	if err != nil { return nil, false, err }
	return result, duplicate, nil
}
