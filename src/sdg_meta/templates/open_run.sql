-- [[ banner ]]
DELETE FROM [[ control ]].PIPELINE_RUN WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]';
INSERT INTO [[ control ]].PIPELINE_RUN (PIPELINE, RUN_ID, PERIOD, STATUS, STARTED_AT, UPDATED_AT)
SELECT '[[ pipeline.pipeline ]]', '[[ run_id ]]', '[[ period ]]', 'RUNNING',
       CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ;
