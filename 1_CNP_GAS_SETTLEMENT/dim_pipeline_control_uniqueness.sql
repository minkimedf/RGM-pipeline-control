/* 
PIPELINE UNIQUENESS
1. CNP_GAS_SETTLEMENT
*/

USE DATABASE "${ev_database_retail}";
SET PIPELINE_NAME = '1_CNP_GAS_SETTLEMENT';
SET RUN_ID = (SELECT COALESCE(MAX(RUN_ID), 0) AS RUN_ID FROM "${ev_database_finance}".CONTROL.dim_pipeline_control_source
where PIPELINE_NAME = $PIPELINE_NAME);

-- output ALPX
SET TALPX = '${ev_database_retail}' || '.B2S_STAGING.ALPX';

-- OUTPUTS
SET Tout1 = '${ev_database_retail}' || '.B2S_STAGING.ALL_GINA_SETTLEMENT_GAS_DAILY_TEMP';
SET Tout2 = '${ev_database_retail}' || '.B2S_STAGING.ALL_GINA_SETTLEMENT_GAS_DAILY';

SET PIPELINE_START_TIME = (
  SELECT COALESCE(
           MAX(PIPELINE_START_TIME),
           '0000-01-01 00:00:00'::TIMESTAMP_NTZ
         )
  FROM "${ev_database_finance}".CONTROL.DIM_PIPELINE_CONTROL_SOURCE
  WHERE PIPELINE_NAME = $PIPELINE_NAME
);

SET DUPLICATE_EXPECTED_FLAG = TRUE;
SET DUPLICATE_THRESHOLD = 0.001;


INSERT INTO "${ev_database_finance}".CONTROL.DIM_PIPELINE_CONTROL_UNIQUENESS (
    RUN_ID,
    PIPELINE_NAME,
    PIPELINE_START_TIME,
    JOB_START_TIME,
    SINK_TABLE,
    TOTAL_RECORDS,
    UNIQUE_RECORDS,
    DUPLICATE_COUNT,
    DUPLICATE_PERCENTAGE,
    DUPLICATE_THRESHOLD,
    DUPLICATE_EXPECTED_FLAG,
    UNIQUENESS_STATUS
)

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $TALPX AS sink_table,
    total_records,
    unique_records,
    total_records - unique_records AS duplicate_count,
    (total_records - unique_records) / NULLIF(total_records, 0) AS duplicate_percentage,
    $DUPLICATE_THRESHOLD,
    $DUPLICATE_EXPECTED_FLAG AS DUPLICATE_EXPECTED_FLAG,
    CASE 
        WHEN total_records = 0 THEN 'NO_DATA'
        WHEN (total_records - unique_records) / NULLIF(total_records, 0) > $DUPLICATE_THRESHOLD THEN 'FAIL' 
        ELSE 'PASS' 
    END AS uniqueness_status
    
FROM (
    SELECT COUNT(*) AS total_records, COUNT(DISTINCT HASH(*)) AS unique_records
    FROM table($TALPX)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $Tout1 AS sink_table,
    total_records,
    unique_records,
    total_records - unique_records AS duplicate_count,
    (total_records - unique_records) / NULLIF(total_records, 0) AS duplicate_percentage,
    $DUPLICATE_THRESHOLD,
    $DUPLICATE_EXPECTED_FLAG AS DUPLICATE_EXPECTED_FLAG,
    CASE 
        WHEN total_records = 0 THEN 'NO_DATA'
        WHEN (total_records - unique_records) / NULLIF(total_records, 0) > $DUPLICATE_THRESHOLD THEN 'FAIL' 
        ELSE 'PASS' 
    END AS uniqueness_status

FROM (
    SELECT COUNT(*) AS total_records, COUNT(DISTINCT HASH(*)) AS unique_records
    FROM table($Tout1)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $Tout2 AS sink_table,
    total_records,
    unique_records,
    total_records - unique_records AS duplicate_count,
    (total_records - unique_records) / NULLIF(total_records, 0) AS duplicate_percentage,
    $DUPLICATE_THRESHOLD,
    $DUPLICATE_EXPECTED_FLAG AS DUPLICATE_EXPECTED_FLAG,
    CASE 
        WHEN total_records = 0 THEN 'NO_DATA'
        WHEN (total_records - unique_records) / NULLIF(total_records, 0) > $DUPLICATE_THRESHOLD THEN 'FAIL' 
        ELSE 'PASS' 
    END AS uniqueness_status

FROM (
    SELECT COUNT(*) AS total_records, COUNT(DISTINCT HASH(*)) AS unique_records
    FROM table($Tout2)
);