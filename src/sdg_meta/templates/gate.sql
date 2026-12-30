-- [[ banner ]]
-- Stops the run if a check with severity "error" failed. Warnings stay in CHECK_RESULT.
SELECT COUNT(*) = 0 AS NO_FAILED_CHECKS
FROM [[ control ]].CHECK_RESULT
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]' AND ENTITY = '[[ e.entity ]]'
  AND SEVERITY = 'error' AND FAILED_ROWS > 0
