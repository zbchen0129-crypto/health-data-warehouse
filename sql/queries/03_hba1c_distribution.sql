SELECT provider,
       COUNT(*) FILTER (WHERE result_value < 5.7) AS bucket_lt_5_7,
       COUNT(*) FILTER (WHERE result_value >= 5.7 AND result_value < 6.5) AS bucket_5_7_to_6_5,
       COUNT(*) FILTER (WHERE result_value >= 6.5) AS bucket_ge_6_5,
       ROUND(AVG(result_value), 2) AS mean_value
FROM health_records
WHERE resource_type = 'Observation' AND code = '4548-4'
  AND result_unit = '%'
  AND "date" BETWEEN DATE '2025-01-01' AND DATE '2025-01-31'
GROUP BY provider
ORDER BY provider
