-- Metric view check: the governed KPI, computed through the metric view and
-- compared with the same number computed straight from the gold fact.
-- Records its result in ops.quality_results for the quality gate and the
-- operations dashboard. Fails the task when the two disagree.
INSERT INTO meridian_t15.ops.quality_results
WITH mv AS (
  SELECT MEASURE(heat_days) AS heat_days FROM meridian_t15.gold.mv_weather_impact
),
fact AS (
  SELECT SUM(is_heat_day) AS heat_days FROM meridian_t15.gold.fct_weather_daily
),
result AS (
  SELECT
    'metric_view_reconciles' AS check_name,
    CASE WHEN mv.heat_days = fact.heat_days THEN 'PASS' ELSE 'FAIL' END AS status,
    CONCAT('mv=', CAST(mv.heat_days AS STRING), ' fact=', CAST(fact.heat_days AS STRING)) AS details,
    current_timestamp() AS checked_at
  FROM mv CROSS JOIN fact
)
SELECT * FROM result;

SELECT check_name, status, details FROM meridian_t15.ops.quality_results
WHERE check_name = 'metric_view_reconciles'
ORDER BY checked_at DESC LIMIT 1;
