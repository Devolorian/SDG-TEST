-- [[ banner ]]
UPDATE [[ control ]].PIPELINE_RUN
SET STATUS = '[[ status ]]', UPDATED_AT = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]'
