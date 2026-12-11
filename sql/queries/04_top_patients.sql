SELECT provider, patient_id, COUNT(*) AS test_count
FROM health_records
WHERE resource_type = 'Observation'
  AND "date" BETWEEN DATE '2025-01-01' AND DATE '2025-01-31'
GROUP BY provider, patient_id
ORDER BY test_count DESC, provider, patient_id
LIMIT 10
