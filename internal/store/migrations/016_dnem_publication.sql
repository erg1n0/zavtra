-- Only complete validated miyinvertor DnEM publications populate this catalogue.
-- No bootstrap/backfill from historical mappings: those do not prove current membership.
CREATE TABLE dnem_publication (
 source_id TEXT NOT NULL CHECK (source_id='miyinvertor'),
 region_id TEXT NOT NULL CHECK (region_id='dnipro'),
 operator_id TEXT NOT NULL CHECK (operator_id='dnem'),
 digest TEXT NOT NULL CHECK (length(digest)>0),
 fetched_at TEXT NOT NULL CHECK (length(fetched_at)>0),
 PRIMARY KEY (source_id,region_id,operator_id),
 FOREIGN KEY (region_id,operator_id) REFERENCES operators(region_id,id)
);
CREATE TABLE dnem_publication_queues (
 source_id TEXT NOT NULL,
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 queue_key TEXT NOT NULL CHECK (
  length(CAST(queue_key AS BLOB)) BETWEEN 3 AND 32
  AND queue_key NOT GLOB '*[^0-9.]*'
  AND instr(queue_key,'.')>1
  AND instr(queue_key,'.')<length(queue_key)
  AND length(queue_key)-length(replace(queue_key,'.',''))=1
 ),
 PRIMARY KEY (source_id,region_id,operator_id,queue_key),
 FOREIGN KEY (source_id,region_id,operator_id) REFERENCES dnem_publication(source_id,region_id,operator_id) ON DELETE CASCADE,
 FOREIGN KEY (region_id,operator_id,queue_key) REFERENCES queues(region_id,operator_id,queue_key)
);
CREATE TRIGGER dnem_publication_queue_bound BEFORE INSERT ON dnem_publication_queues
WHEN (SELECT count(*) FROM dnem_publication_queues)>=256
BEGIN
 SELECT RAISE(ABORT,'dnem catalogue exceeds queue bound');
END;
