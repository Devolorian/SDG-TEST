-- [[ banner ]]
-- Each check counts the rows that break a rule. 0 means passed.
DELETE FROM [[ control ]].CHECK_RESULT
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]' AND ENTITY = '[[ e.entity ]]';
INSERT INTO [[ control ]].CHECK_RESULT (PIPELINE, RUN_ID, ENTITY, PERIOD, CHECK_NAME, SEVERITY, FAILED_ROWS, CHECKED_AT)
WITH loaded AS (
  SELECT * FROM [[ table ]] WHERE _PERIOD = '[[ period ]]'
),
typed AS (
  SELECT
[% for c in e.columns %]    [[ c.name | upper | try_cast(c.type) ]] AS [[ c.name | upper ]][[ "," if not loop.last ]]
[% endfor %]  FROM loaded
),
results AS (
[% for c in checks %]  SELECT '[[ c.name ]]' AS CHECK_NAME, '[[ c.severity ]]' AS SEVERITY, ([[ c.sql ]]) AS FAILED_ROWS[[ "\n  UNION ALL" if not loop.last ]]
[% endfor %])
SELECT '[[ pipeline.pipeline ]]', '[[ run_id ]]', '[[ e.entity ]]', '[[ period ]]', CHECK_NAME, SEVERITY, FAILED_ROWS,
       CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
FROM results;
