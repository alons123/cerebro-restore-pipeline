-- ============================================================================
-- ANALYTICS QUERIES
-- Operation: Cerebro Restore
-- ============================================================================

-- ----------------------------------------------------------------------------
-- CHALLENGE QUESTION 1: The Hulk Factor
-- Which hero has the highest average energy_output during missions 
-- classified as "High Risk"? (structural damage > 10,000)
-- ----------------------------------------------------------------------------

WITH high_risk_missions AS (
    SELECT mission_key
    FROM dw.dim_missions
    WHERE risk_level = 'High Risk'
      AND structural_damage > 10000
),
hero_energy_high_risk AS (
    SELECT 
        h.hero_id,
        h.name,
        h.alter_ego,
        AVG(fb.avg_energy_output) as avg_energy_output,
        COUNT(DISTINCT fb.mission_key) as high_risk_mission_count,
        MAX(fb.max_energy_output) as peak_energy_output
    FROM dw.fact_biometrics fb
    JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key
    JOIN high_risk_missions hrm ON hrm.mission_key = fb.mission_key
    GROUP BY h.hero_id, h.name, h.alter_ego
)
SELECT 
    hero_id,
    name,
    alter_ego,
    ROUND(avg_energy_output, 2) as avg_energy_output,
    high_risk_mission_count,
    peak_energy_output,
    'HULK FACTOR WINNER' as status
FROM hero_energy_high_risk
ORDER BY avg_energy_output DESC
LIMIT 1;

-- Additional analysis: Top 5 heroes by energy output in high-risk missions
SELECT 
    h.hero_id,
    h.name,
    h.alter_ego,
    ROUND(AVG(fb.avg_energy_output), 2) as avg_energy_output,
    ROUND(AVG(fb.max_energy_output), 2) as avg_peak_energy,
    COUNT(DISTINCT fb.mission_key) as high_risk_missions
FROM dw.fact_biometrics fb
JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key
JOIN dw.dim_missions m ON m.mission_key = fb.mission_key
WHERE m.risk_level = 'High Risk'
  AND m.structural_damage > 10000
GROUP BY h.hero_id, h.name, h.alter_ego
ORDER BY avg_energy_output DESC
LIMIT 5;


-- ----------------------------------------------------------------------------
-- CHALLENGE QUESTION 2: Reliability
-- Which hero has participated in the most successful missions, and what is
-- their average stress level during those missions?
-- ----------------------------------------------------------------------------

WITH hero_successful_missions AS (
    SELECT 
        h.hero_id,
        h.name,
        h.alter_ego,
        COUNT(DISTINCT m.mission_key) as successful_mission_count,
        AVG(fb.avg_stress_level) as avg_stress_level,
        MAX(fb.max_stress_level) as peak_stress_level,
        ROUND(AVG(fb.avg_heart_rate), 2) as avg_heart_rate
    FROM dw.dim_heroes h
    JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
    JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key
    LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key 
                                     AND fb.mission_key = m.mission_key
    WHERE m.outcome = 'Success'
    GROUP BY h.hero_id, h.name, h.alter_ego
)
SELECT 
    hero_id,
    name,
    alter_ego,
    successful_mission_count,
    ROUND(avg_stress_level, 2) as avg_stress_level,
    peak_stress_level,
    avg_heart_rate,
    'MOST RELIABLE HERO' as status
FROM hero_successful_missions
ORDER BY successful_mission_count DESC, avg_stress_level ASC
LIMIT 1;

-- Additional analysis: Success rate by hero
SELECT 
    h.hero_id,
    h.name,
    COUNT(DISTINCT m.mission_key) as total_missions,
    SUM(CASE WHEN m.outcome = 'Success' THEN 1 ELSE 0 END) as successful_missions,
    ROUND(
        100.0 * SUM(CASE WHEN m.outcome = 'Success' THEN 1 ELSE 0 END) / 
        COUNT(DISTINCT m.mission_key), 
        2
    ) as success_rate_pct,
    ROUND(AVG(CASE WHEN m.outcome = 'Success' 
                   THEN fb.avg_stress_level 
                   END), 2) as avg_stress_on_success
FROM dw.dim_heroes h
JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key
LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key 
                                 AND fb.mission_key = m.mission_key
GROUP BY h.hero_id, h.name
ORDER BY success_rate_pct DESC, successful_missions DESC;


-- ----------------------------------------------------------------------------
-- BONUS ANALYTICS: Additional Insights
-- ----------------------------------------------------------------------------

-- Mission Performance Summary
SELECT 
    m.mission_id,
    m.location,
    m.timestamp_utc::date as mission_date,
    m.outcome,
    m.risk_level,
    m.structural_damage,
    COUNT(DISTINCT bmh.hero_key) as heroes_deployed,
    ROUND(AVG(fb.avg_energy_output), 2) as avg_team_energy,
    ROUND(AVG(fb.avg_stress_level), 2) as avg_team_stress
FROM dw.dim_missions m
LEFT JOIN dw.bridge_mission_hero bmh ON bmh.mission_key = m.mission_key
LEFT JOIN dw.fact_biometrics fb ON fb.mission_key = m.mission_key
GROUP BY m.mission_key, m.mission_id, m.location, m.timestamp_utc, 
         m.outcome, m.risk_level, m.structural_damage
ORDER BY m.timestamp_utc DESC;

-- Hero Performance Matrix
SELECT 
    h.name,
    COUNT(DISTINCT bmh.mission_key) as total_missions,
    ROUND(AVG(fb.avg_energy_output), 2) as avg_energy,
    ROUND(AVG(fb.avg_stress_level), 2) as avg_stress,
    ROUND(AVG(fb.avg_heart_rate), 2) as avg_heart_rate,
    SUM(CASE WHEN m.risk_level = 'High Risk' THEN 1 ELSE 0 END) as high_risk_missions,
    ROUND(
        100.0 * SUM(CASE WHEN m.outcome = 'Success' THEN 1 ELSE 0 END) / 
        COUNT(DISTINCT bmh.mission_key), 
        2
    ) as success_rate
FROM dw.dim_heroes h
LEFT JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
LEFT JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key
LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key 
                                 AND fb.mission_key = m.mission_key
GROUP BY h.hero_key, h.name
ORDER BY total_missions DESC;

-- Team Composition Analysis
-- Which combinations of heroes work best together?
WITH mission_teams AS (
    SELECT 
        m.mission_id,
        m.outcome,
        m.structural_damage,
        STRING_AGG(h.name, ', ' ORDER BY h.name) as team_composition,
        COUNT(DISTINCT h.hero_key) as team_size
    FROM dw.dim_missions m
    JOIN dw.bridge_mission_hero bmh ON bmh.mission_key = m.mission_key
    JOIN dw.dim_heroes h ON h.hero_key = bmh.hero_key
    GROUP BY m.mission_key, m.mission_id, m.outcome, m.structural_damage
)
SELECT 
    team_size,
    COUNT(*) as missions_with_this_size,
    SUM(CASE WHEN outcome = 'Success' THEN 1 ELSE 0 END) as successful,
    ROUND(
        100.0 * SUM(CASE WHEN outcome = 'Success' THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) as success_rate,
    ROUND(AVG(structural_damage), 2) as avg_damage
FROM mission_teams
GROUP BY team_size
ORDER BY team_size;

-- Stress Analysis: Who handles pressure best?
SELECT 
    h.name,
    m.risk_level,
    COUNT(*) as missions,
    ROUND(AVG(fb.avg_stress_level), 2) as avg_stress,
    ROUND(STDDEV(fb.avg_stress_level), 2) as stress_variability,
    MIN(fb.max_stress_level) as min_peak_stress,
    MAX(fb.max_stress_level) as max_peak_stress
FROM dw.fact_biometrics fb
JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key
JOIN dw.dim_missions m ON m.mission_key = fb.mission_key
GROUP BY h.hero_key, h.name, m.risk_level
ORDER BY m.risk_level DESC, avg_stress ASC;

-- Timeline Analysis: Mission activity over time
SELECT 
    DATE_TRUNC('month', m.timestamp_utc) as month,
    COUNT(DISTINCT m.mission_key) as total_missions,
    SUM(CASE WHEN m.outcome = 'Success' THEN 1 ELSE 0 END) as successful,
    SUM(m.structural_damage) as total_damage,
    SUM(m.civilian_casualties) as total_casualties,
    COUNT(DISTINCT bmh.hero_key) as unique_heroes_deployed
FROM dw.dim_missions m
LEFT JOIN dw.bridge_mission_hero bmh ON bmh.mission_key = m.mission_key
GROUP BY DATE_TRUNC('month', m.timestamp_utc)
ORDER BY month;

-- Data Quality Metrics
SELECT 
    'Heroes' as dimension,
    COUNT(*) as record_count,
    COUNT(DISTINCT hero_id) as unique_ids
FROM dw.dim_heroes
UNION ALL
SELECT 
    'Missions' as dimension,
    COUNT(*) as record_count,
    COUNT(DISTINCT mission_id) as unique_ids
FROM dw.dim_missions
UNION ALL
SELECT 
    'Biometrics (Aggregated)' as dimension,
    COUNT(*) as record_count,
    COUNT(DISTINCT (mission_key, hero_key, timestamp_minute)) as unique_records
FROM dw.fact_biometrics;

