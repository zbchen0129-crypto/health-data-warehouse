SELECT "date" AS reported_date, COUNT(*) AS results
FROM health_records
WHERE resource_type = 'Observation'
  AND "date" BETWEEN DATE '2025-01-08' AND DATE '2025-01-21'
GROUP BY "date"
ORDER BY "date"
