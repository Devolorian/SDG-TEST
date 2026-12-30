-- [[ banner ]]
UPDATE [[ control ]].PIPELINE_RUN
SET STATUS = '[[ status ]]', UPDATED_AT = SYSDATE()[[ ", LOADED_AT = SYSDATE()" if status == "LOADED" ]]
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]'[[ " AND STATUS <> 'SUCCESS'" if status == "FAILED" ]]
