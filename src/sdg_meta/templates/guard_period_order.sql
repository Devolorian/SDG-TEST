-- [[ banner ]]
-- An older period loaded after a newer one would corrupt the satellites' history.
SELECT COALESCE(MAX(PERIOD), '') <= '[[ period ]]' AS PERIOD_IS_NOT_OLDER
FROM [[ control ]].PIPELINE_RUN
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND STATUS IN ('LOADED', 'SUCCESS')
