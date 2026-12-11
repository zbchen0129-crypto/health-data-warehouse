WITH duplicate_keys AS (
    SELECT provider, resource_type, record_id
    FROM curated
    GROUP BY provider, resource_type, record_id
    HAVING COUNT(*) > 1
)
SELECT
    COUNT(*) AS curated_rows,
    (SELECT COUNT(*) FROM duplicate_keys) AS duplicate_keys,
    COALESCE(SUM(CASE WHEN provider IS NULL OR resource_type IS NULL OR record_id IS NULL
                           OR patient_id IS NULL OR event_ts IS NULL OR date IS NULL
                      THEN 1 ELSE 0 END), 0) AS rows_missing_keys
FROM curated
