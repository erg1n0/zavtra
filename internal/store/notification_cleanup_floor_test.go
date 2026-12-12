package store

import (
	"context"
	"testing"
)

func TestQualifiedNotificationReaderEnforcesRecordedFloor(t *testing.T) {
	db, _ := terminalFixture(t, 0)
	if _, err := db.Exec(`INSERT INTO notification_qualified_aggregates(cohort_id,period,metric,region_id,operator_id,queue_key,count,anonymity_floor,aggregation_version,expires_at) VALUES('cohort','2020-01','sent','','','',10,5,1,'2099-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	got, err := ReadQualifiedNotificationAggregates(context.Background(), db, 6)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("reader disclosed lower floor: %+v", got)
	}
}
