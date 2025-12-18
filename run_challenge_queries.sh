#!/bin/bash
# Run the challenge queries against the data warehouse

echo "================================================================"
echo "CHALLENGE QUERY 1: THE HULK FACTOR"
echo "Which hero has highest energy output in high-risk missions?"
echo "================================================================"
echo ""

cat << 'EOF' | DOCKER_CLI_HINTS=false docker exec -i heroes_postgres_1 psql -U dwuser -d datawarehouse
SELECT 
    h.hero_id, h.name, h.alter_ego,
    ROUND(AVG(fb.avg_energy_output), 2) as avg_energy_output,
    COUNT(DISTINCT fb.mission_key) as high_risk_mission_count,
    MAX(fb.max_energy_output) as peak_energy_output,
    'HULK FACTOR WINNER' as status
FROM dw.fact_biometrics fb
JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key
JOIN dw.dim_missions m ON m.mission_key = fb.mission_key
WHERE m.risk_level = 'High Risk'
  AND m.structural_damage > 10000
GROUP BY h.hero_id, h.name, h.alter_ego
ORDER BY avg_energy_output DESC
LIMIT 1;
EOF

echo ""
echo "================================================================"
echo "CHALLENGE QUERY 2: RELIABILITY"
echo "Which hero has most successful missions and their stress level?"
echo "================================================================"
echo ""

cat << 'EOF' | DOCKER_CLI_HINTS=false docker exec -i heroes_postgres_1 psql -U dwuser -d datawarehouse
SELECT 
    h.hero_id, h.name, h.alter_ego,
    COUNT(DISTINCT m.mission_key) as successful_mission_count,
    ROUND(AVG(fb.avg_stress_level), 2) as avg_stress_level,
    MAX(fb.max_stress_level) as peak_stress_level,
    ROUND(AVG(fb.avg_heart_rate), 2) as avg_heart_rate,
    'MOST RELIABLE HERO' as status
FROM dw.dim_heroes h
JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key
LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key AND fb.mission_key = m.mission_key
WHERE m.outcome = 'Success'
GROUP BY h.hero_id, h.name, h.alter_ego
ORDER BY successful_mission_count DESC, avg_stress_level ASC
LIMIT 1;
EOF

echo ""
echo "================================================================"
echo "Done!"
echo "================================================================"

