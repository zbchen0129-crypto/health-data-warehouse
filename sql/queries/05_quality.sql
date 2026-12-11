WITH duplicate_keys AS (
    SELECT provider, resource_type, record_id
    FROM health_records
    GROUP BY provider, resource_type, record_id
    HAVING COUNT(*) > 1
), by_provider AS (
    SELECT provider, COUNT(*) AS duplicate_keys
    FROM duplicate_keys
    GROUP BY provider
)
SELECT h.provider, COUNT(*) AS rows,
       COUNT(*) FILTER (
           WHERE h.record_id IS NULL OR h.patient_id IS NULL
              OR h.event_ts IS NULL OR h.resource_type IS NULL OR h."date" IS NULL
       ) AS rows_missing_keys,
       COALESCE(MAX(d.duplicate_keys), 0) AS duplicate_keys
FROM health_records h
LEFT JOIN by_provider d ON h.provider = d.provider
GROUP BY h.provider
ORDER BY h.provider
