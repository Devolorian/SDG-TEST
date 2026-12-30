-- [[ banner ]]
-- Allowed: the first load, the latest period again, or the month after it once it is finished.
-- A failed run counts if it had begun to change the vault (LOADED_AT): its month can be repeated, and the next one waits.
-- An older period would corrupt the satellites' history; a skipped or unfinished one would leave a gap in it.
WITH latest AS (
  SELECT PERIOD, STATUS
  FROM [[ control ]].PIPELINE_RUN
  WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND (STATUS IN ('LOADED', 'SUCCESS') OR LOADED_AT IS NOT NULL)
  QUALIFY ROW_NUMBER() OVER (ORDER BY PERIOD DESC, STARTED_AT DESC) = 1
)
SELECT COUNT(*) = COUNT(IFF(
  PERIOD = '[[ period ]]'
  OR (STATUS = 'SUCCESS' AND TO_DATE(PERIOD || '01', 'YYYYMMDD') = ADD_MONTHS(TO_DATE('[[ period ]]' || '01', 'YYYYMMDD'), -1)),
  1, NULL)) AS PERIOD_IS_REPEATED_OR_NEXT
FROM latest
