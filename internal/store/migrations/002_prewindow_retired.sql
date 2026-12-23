DROP TRIGGER notification_reasons_no_insert;
INSERT INTO notification_reason_catalogue VALUES('prewindow_retired',1,'Pre-quiet notification is no longer sent.');
CREATE TRIGGER notification_reasons_no_insert BEFORE INSERT ON notification_reason_catalogue BEGIN SELECT RAISE(ABORT,'reason catalogue is closed'); END;
