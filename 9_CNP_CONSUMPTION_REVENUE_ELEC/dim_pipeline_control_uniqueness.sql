/* 
PIPELINE UNIQUENESS
9. CNP_CONSUMPTION_REVENUE_ELEC
*/

USE DATABASE "${ev_database_retail}";
SET PIPELINE_NAME = '9_CNP_CONSUMPTION_REVENUE_ELEC';
SET RUN_ID = (SELECT COALESCE(MAX(RUN_ID), 0) AS RUN_ID FROM "${ev_database_finance}".CONTROL.dim_pipeline_control_source
where PIPELINE_NAME = $PIPELINE_NAME);

-- DUAL FUEL FLAG SAP
SET TDUAL_FUEL_FLAG_SAP = '${ev_database_retail}' || '.B2S_STAGING.DUAL_FUEL_FLAG_SAP';

-- outputs1
SET KR = '${ev_database_retail}' || '.B2S_STAGING.KR_ELEC';
SET SAP = '${ev_database_retail}' || '.B2S_STAGING.SAP_ELEC';
SET HH = '${ev_database_retail}' || '.B2S_STAGING.HH';
SET NHH = '${ev_database_retail}' || '.B2S_STAGING.NHH';
SET UNBILL = '${ev_database_retail}' || '.B2S_STAGING.UNBILL_ELEC';

SET TOUTPUT1 ='${ev_database_retail}' || '.B2S_OUTPUTS.FDS_ALL_BVS_CONSUMPTIONREVENUE_ELEC_MPANDAILY';

-- OUTPUTS2
SET TOUTPUT2 ='${ev_database_retail}' || '.B2S_OUTPUTS.FDS_ALL_BVS_CONSUMPTIONREVENUE_ELEC_MPANMONTHLY';
SET TFDS_ALL_BVS_CONSUMPTIONREVENUE_LOG ='${ev_database_retail}' || '.B2S_OUTPUTS.FDS_ALL_BVS_CONSUMPTIONREVENUE_LOG';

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
    $TDUAL_FUEL_FLAG_SAP AS sink_table,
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
    FROM table($TDUAL_FUEL_FLAG_SAP)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $KR AS sink_table,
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
    FROM table($KR)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $SAP AS sink_table,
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
    FROM table($SAP)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $HH AS sink_table,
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
    FROM table($HH)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $NHH AS sink_table,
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
    FROM table($NHH)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $UNBILL AS sink_table,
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
    FROM table($UNBILL)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $TOUTPUT1 AS sink_table,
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
    FROM table($TOUTPUT1)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $TOUTPUT2 AS sink_table,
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
    FROM table($TOUTPUT2)
)

UNION ALL

SELECT 
    $RUN_ID AS RUN_ID,
    $PIPELINE_NAME AS PIPELINE_NAME,
    $PIPELINE_START_TIME AS PIPELINE_START_TIME,
    CONVERT_TIMEZONE('UTC', 'Europe/London', CURRENT_TIMESTAMP()) AS JOB_START_TIME,
    $TFDS_ALL_BVS_CONSUMPTIONREVENUE_LOG AS sink_table,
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
    FROM table($TFDS_ALL_BVS_CONSUMPTIONREVENUE_LOG)
)

;
