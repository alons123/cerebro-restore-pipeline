#!/usr/bin/env python3
"""
View Challenge Query Results
Run this from your host machine (not inside Docker)
"""
import psycopg2
from psycopg2 import sql

# Connect to the database (exposed on localhost:5432)
try:
    conn = psycopg2.connect(
        host='localhost',
        port=5432,
        dbname='datawarehouse',
        user='dwuser',
        password='dwpassword'
    )
    cursor = conn.cursor()
    
    print("=" * 80)
    print("CHALLENGE QUERY 1: THE HULK FACTOR")
    print("Which hero has highest energy output in high-risk missions?")
    print("=" * 80)
    
    cursor.execute("""
        SELECT 
            h.hero_id, h.name, h.alter_ego,
            ROUND(AVG(fb.avg_energy_output), 2) as avg_energy_output,
            COUNT(DISTINCT fb.mission_key) as high_risk_mission_count,
            MAX(fb.max_energy_output) as peak_energy_output
        FROM dw.fact_biometrics fb
        JOIN dw.dim_heroes h ON h.hero_key = fb.hero_key
        JOIN dw.dim_missions m ON m.mission_key = fb.mission_key
        WHERE m.risk_level = 'High Risk'
          AND m.structural_damage > 10000
        GROUP BY h.hero_id, h.name, h.alter_ego
        ORDER BY avg_energy_output DESC
        LIMIT 1
    """)
    
    result = cursor.fetchone()
    if result:
        print(f"\n🏆 WINNER: {result[1]} ({result[2]})")
        print(f"   Hero ID: {result[0]}")
        print(f"   Average Energy Output: {result[3]}")
        print(f"   High Risk Mission Count: {result[4]}")
        print(f"   Peak Energy Output: {result[5]}")
    else:
        print("\nNo results found")
    
    print("\n" + "=" * 80)
    print("CHALLENGE QUERY 2: RELIABILITY")
    print("Which hero has most successful missions and their stress level?")
    print("=" * 80)
    
    cursor.execute("""
        SELECT 
            h.hero_id, h.name, h.alter_ego,
            COUNT(DISTINCT m.mission_key) as successful_mission_count,
            ROUND(AVG(fb.avg_stress_level), 2) as avg_stress_level,
            MAX(fb.max_stress_level) as peak_stress_level,
            ROUND(AVG(fb.avg_heart_rate), 2) as avg_heart_rate
        FROM dw.dim_heroes h
        JOIN dw.bridge_mission_hero bmh ON bmh.hero_key = h.hero_key
        JOIN dw.dim_missions m ON m.mission_key = bmh.mission_key
        LEFT JOIN dw.fact_biometrics fb ON fb.hero_key = h.hero_key AND fb.mission_key = m.mission_key
        WHERE m.outcome = 'Success'
        GROUP BY h.hero_id, h.name, h.alter_ego
        ORDER BY successful_mission_count DESC, avg_stress_level ASC
        LIMIT 1
    """)
    
    result = cursor.fetchone()
    if result:
        print(f"\n🏆 MOST RELIABLE: {result[1]} ({result[2]})")
        print(f"   Hero ID: {result[0]}")
        print(f"   Successful Mission Count: {result[3]}")
        print(f"   Average Stress Level: {result[4]}")
        print(f"   Peak Stress Level: {result[5]}")
        print(f"   Average Heart Rate: {result[6]}")
    else:
        print("\nNo results found")
    
    print("\n" + "=" * 80)
    print("BONUS: DATA WAREHOUSE SUMMARY")
    print("=" * 80)
    
    cursor.execute("""
        SELECT 'Heroes' as table_name, COUNT(*) as records FROM dw.dim_heroes
        UNION ALL
        SELECT 'Missions', COUNT(*) FROM dw.dim_missions
        UNION ALL
        SELECT 'Mission-Hero Relationships', COUNT(*) FROM dw.bridge_mission_hero
        UNION ALL
        SELECT 'Biometric Facts', COUNT(*) FROM dw.fact_biometrics
        UNION ALL
        SELECT 'Quarantined Records', COUNT(*) FROM staging.quarantine
    """)
    
    results = cursor.fetchall()
    print()
    for table, count in results:
        print(f"  {table:30s}: {count:6d} records")
    
    print("\n" + "=" * 80)
    print("✅ All challenge queries completed successfully!")
    print("=" * 80)
    
    cursor.close()
    conn.close()

except psycopg2.Error as e:
    print(f"❌ Database error: {e}")
except Exception as e:
    print(f"❌ Error: {e}")

