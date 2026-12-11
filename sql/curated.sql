-- canonical_input has the same column contract in DuckDB and Spark.
SELECT DISTINCT
    provider,
    resource_type,
    record_id,
    patient_id,
    encounter_id,
    CAST(event_ts AS TIMESTAMP) AS event_ts,
    code,
    result_value,
    result_unit,
    note,
    CAST(CAST(event_ts AS TIMESTAMP) AS DATE) AS date
FROM canonical_input
