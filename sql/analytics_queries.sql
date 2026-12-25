-- Cold-chain compliance analytics (Azure SQL / T-SQL).
-- Run against dbo.temperature_alerts and dbo.gold_window_aggregates.

-- 1) Fleet compliance % (share of readings inside the 2-8 °C safe range)
SELECT
    SUM(reading_count)                                   AS total_readings,
    SUM(breach_reading_count)                            AS breach_readings,
    100.0 * (SUM(reading_count) - SUM(breach_reading_count))
        / SUM(reading_count)                             AS compliance_pct
FROM dbo.gold_window_aggregates;

-- 2) Worst trucks by compliance (who needs maintenance first?)
SELECT
    truck_id,
    SUM(reading_count)                                   AS readings,
    SUM(breach_reading_count)                            AS breach_readings,
    100.0 * (SUM(reading_count) - SUM(breach_reading_count))
        / SUM(reading_count)                             AS compliance_pct,
    MIN(min_temperature_c)                               AS coldest_c,
    MAX(max_temperature_c)                               AS hottest_c
FROM dbo.gold_window_aggregates
GROUP BY truck_id
ORDER BY compliance_pct ASC;

-- 3) Breach episodes with detection delay (episode start -> alert raised)
SELECT
    alert_id,
    truck_id,
    episode_start,
    detected_at,
    DATEDIFF(MINUTE, episode_start, detected_at)         AS detection_delay_min,
    latest_temperature_c
FROM dbo.temperature_alerts
WHERE alert_type = 'temperature_breach'
ORDER BY detected_at;

-- 4) Breach duration per truck: consecutive 5-minute windows containing
--    breach readings, summed as approximate minutes out of range.
SELECT
    truck_id,
    COUNT(*)                                             AS breach_windows,
    COUNT(*) * 5                                         AS approx_breach_minutes
FROM dbo.gold_window_aggregates
WHERE breach_reading_count > 0
GROUP BY truck_id
ORDER BY approx_breach_minutes DESC;

-- 5) Hourly fleet compliance trend (for the Power BI line chart)
SELECT
    DATEADD(HOUR, DATEDIFF(HOUR, 0, window_start), 0)    AS hour_start,
    SUM(reading_count)                                   AS readings,
    100.0 * (SUM(reading_count) - SUM(breach_reading_count))
        / SUM(reading_count)                             AS compliance_pct
FROM dbo.gold_window_aggregates
GROUP BY DATEADD(HOUR, DATEDIFF(HOUR, 0, window_start), 0)
ORDER BY hour_start;

-- 6) Sensor dropouts (silent trucks = possible sensor/battery failure)
SELECT alert_id, truck_id, episode_start, detected_at, detail
FROM dbo.temperature_alerts
WHERE alert_type = 'sensor_dropout'
ORDER BY detected_at;
