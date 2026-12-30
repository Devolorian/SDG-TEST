-- [[ banner ]]
UPDATE [[ control ]].PIPELINE_RUN
SET STATUS = '[[ status ]]', UPDATED_AT = SYSDATE()
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]'
