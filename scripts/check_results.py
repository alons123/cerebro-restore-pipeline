#!/usr/bin/env python3
"""
Script to check the ETL results in the data warehouse
"""
import psycopg2

# Database connection
conn = psycopg2.connect(
    host='postgres',
    port=5432,
    dbname='datawarehouse',
    user='dwuser',
    password='dwpassword'
)

cursor = conn.cursor()

print("=" * 80)
print("DATA WAREHOUSE SUMMARY")
print("=" * 80)

# Summary Statistics
cursor.execute("""
    SELECT 'Heroes' as table_name, COUNT(*) as records FROM dw.dim_heroes
    UNION ALL
    SELECT 'Missions', COUNT(*) FROM dw.dim_missions
    UNION ALL
    SELECT 'Mission-Hero Relationships', COUNT(*) FROM dw.bridge_mission_hero
    UNION ALL
    SELECT 'Biometric Facts', COUNT(*) FROM dw.fact_biometrics
""")
results = cursor.fetchall()
print("\n📊 Record Counts:")
for table, count in results:
    print(f"  {table:30s}: {count:6d}")

print("\n" + "=" * 80)
print("CHALLENGE QUERY 1: THE HULK FACTOR")
print("=" * 80)

# Challenge Query 1
cursor.execute("""
    SELECT h.name, h.alter_ego,
           ROUND(AVG(fb.avg_energy_output), 2) as avg_energy_output,
           COUNT(DISTINCT fb.mission_key) as high_risk_mission_count
    FROM dw.fact_biometrics fb
    JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key
    JOIN dw.dim_missions m ON m.mission_key = fb.mission_key
    WHERE m.risk_level = 'High Risk'
    GROUP BY h.hero_key, h.name, h.alter_ego
    ORDER BY avg_energy_output DESC
    LIMIT 1
""")
result = cursor.fetchone()
if result:
    print(f"\n🏆 Winner: {result[0]} ({result[1]})")
    print(f"   Average Energy Output: {result[2]}")
    print(f"   High Risk Missions: {result[3]}")

print("\n" + "=" * 80)
print("CHALLENGE QUERY 2: RELIABILITY")
print("=" * 80)

# Challenge Query 2
cursor.execute("""
    SELECT h.name, h.alter_ego,
           COUNT(DISTINCT m.mission_key) as successful_mission_count,
           ROUND(AVG(fb.avg_stress_level), 2) as avg_stress_level
    FROM dw.dim_heroes h
    JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
    JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key
    LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key AND fb.mission_key = m.mission_key
    WHERE m.outcome = 'Success'
    GROUP BY h.hero_key, h.name, h.alter_ego
    ORDER BY successful_mission_count DESC, avg_stress_level ASC
    LIMIT 1
""")
result = cursor.fetchone()
if result:
    print(f"\n🏆 Most Reliable Hero: {result[0]} ({result[1]})")
    print(f"   Successful Missions: {result[2]}")
    print(f"   Average Stress Level: {result[3]}")

print("\n" + "=" * 80)
print("BONUS: TOP 5 HEROES BY ENERGY OUTPUT")
print("=" * 80)

cursor.execute("""
    SELECT h.name, h.alter_ego,
           ROUND(AVG(fb.avg_energy_output), 2) as avg_energy,
           COUNT(DISTINCT bmh.mission_key) as total_missions
    FROM dw.dim_heroes h
    JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
    JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key
    GROUP BY h.hero_key, h.name, h.alter_ego
    ORDER BY avg_energy DESC
    LIMIT 5
""")
results = cursor.fetchall()
print()
for i, (name, alter_ego, avg_energy, missions) in enumerate(results, 1):
    print(f"{i}. {name:20s} - Avg Energy: {avg_energy:6.2f} ({missions} missions)")

print("\n" + "=" * 80)

cursor.close()
conn.close()

