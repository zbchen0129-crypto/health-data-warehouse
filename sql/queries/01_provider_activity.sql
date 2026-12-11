SELECT provider,
       COUNT(*) FILTER (WHERE resource_type = 'Patient') AS patients,
       COUNT(*) FILTER (WHERE resource_type = 'Encounter') AS encounters,
       COUNT(*) FILTER (WHERE resource_type = 'Observation') AS lab_results
FROM health_records
WHERE "date" BETWEEN DATE '2025-01-01' AND DATE '2025-01-31'
GROUP BY provider
ORDER BY provider
