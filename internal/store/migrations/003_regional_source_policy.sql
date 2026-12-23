-- Regional source policy migration.
-- The schema and data transformation is executed transactionally by
-- applyRegionalPolicyMigration in Go so the immutable 002 history tables can be
-- rebuilt by the reviewed helpers without duplicating their SQL here.
SELECT 1;
