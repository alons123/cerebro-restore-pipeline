"""
Generate sample datasets for Operation: Cerebro Restore
Simulates the fragmented, corrupted Hydra attack data
"""
import pandas as pd
import json
import random
from datetime import datetime, timedelta
import pyarrow as pa
import pyarrow.parquet as pq

# Set seed for reproducibility
random.seed(42)

def generate_heroes_csv():
    """Generate heroes.csv with duplicates and messy formatting"""
    heroes_data = [
        # Clean records
        {"hero_id": 1, "name": "Spider-Man", "alter_ego": "Peter Parker", "first_appearance": "1962-08-01"},
        {"hero_id": 2, "name": "Iron Man", "alter_ego": "Tony Stark", "first_appearance": "1963-03-01"},
        {"hero_id": 3, "name": "Black Widow", "alter_ego": "Natasha Romanoff", "first_appearance": "1964-04-01"},
        {"hero_id": 4, "name": "Hulk", "alter_ego": "Bruce Banner", "first_appearance": "1962-05-01"},
        {"hero_id": 5, "name": "Thor", "alter_ego": "Thor Odinson", "first_appearance": "1962-08-01"},
        
        # Duplicates with different formatting (Hydra corruption!)
        {"hero_id": 1, "name": "spiderman", "alter_ego": "peter parker", "first_appearance": "1962-08-01"},
        {"hero_id": 2, "name": "IRON MAN", "alter_ego": "Tony  Stark", "first_appearance": "1963-03-01"},
        {"hero_id": 3, "name": "Black-Widow", "alter_ego": "N. Romanoff", "first_appearance": "1964-04-01"},
        
        # Additional heroes
        {"hero_id": 6, "name": "Captain America", "alter_ego": "Steve Rogers", "first_appearance": "1941-03-01"},
        {"hero_id": 7, "name": "Hawkeye", "alter_ego": "Clint Barton", "first_appearance": "1964-09-01"},
        {"hero_id": 8, "name": "Scarlet Witch", "alter_ego": "Wanda Maximoff", "first_appearance": "1964-03-01"},
        
        # More messy duplicates
        {"hero_id": 4, "name": "THE HULK", "alter_ego": "Bruce  Banner", "first_appearance": "1962-05-01"},
        {"hero_id": 6, "name": "captain america", "alter_ego": "Steve Rogers", "first_appearance": "1941-03-01"},
    ]
    
    df = pd.DataFrame(heroes_data)
    df.to_csv("data/raw/heroes.csv", index=False)
    print(f"Generated heroes.csv with {len(df)} records ({len(df) - 8} duplicates)")


def generate_mission_logs_json():
    """Generate mission_logs.json with nested data, missing fields, different timezones"""
    missions = []
    
    # Mission templates
    locations = ["New York", "Tokyo", "London", "Berlin", "Lagos", "Seoul", "Mumbai"]
    outcomes = ["Success", "Success", "Success", "Partial Success", "Failed"]
    
    base_time = datetime(2024, 1, 1, 12, 0, 0)
    
    mission_configs = [
        # Complete missions
        {
            "mission_id": "M001",
            "hero_ids": [1, 2, 6],
            "location": "New York",
            "timestamp": "2024-01-15T14:30:00+00:00",  # UTC
            "outcome": "Success",
            "damage_report": {"structural_damage": 5000, "civilian_casualties": 0, "estimated_cost": 2500000}
        },
        {
            "mission_id": "M002",
            "hero_ids": [4, 5],
            "location": "Tokyo",
            "timestamp": "2024-01-20T09:15:00+09:00",  # JST
            "outcome": "Partial Success",
            "damage_report": {"structural_damage": 15000, "civilian_casualties": 2, "estimated_cost": 8500000}
        },
        {
            "mission_id": "M003",
            "hero_ids": [3, 7],
            "location": "Berlin",
            "timestamp": "2024-02-01T18:45:00-05:00",  # EST
            "outcome": "Success",
            "damage_report": {"structural_damage": 1200, "civilian_casualties": 0, "estimated_cost": 500000}
        },
        # Missing damage report (corruption!)
        {
            "mission_id": "M004",
            "hero_ids": [1, 3, 5],
            "location": "London",
            "timestamp": "2024-02-10T11:00:00+00:00",
            "outcome": "Success"
            # damage_report missing!
        },
        {
            "mission_id": "M005",
            "hero_ids": [2, 4, 6],
            "location": "Lagos",
            "timestamp": "2024-02-15T16:30:00+01:00",  # CET
            "outcome": "Failed",
            "damage_report": {"structural_damage": 25000, "civilian_casualties": 12, "estimated_cost": 15000000}
        },
        {
            "mission_id": "M006",
            "hero_ids": [8],
            "location": "Seoul",
            "timestamp": "2024-03-01T20:00:00+09:00",
            "outcome": "Success",
            "damage_report": {"structural_damage": 3000, "civilian_casualties": 0, "estimated_cost": 1200000}
        },
        # Missing outcome (corruption!)
        {
            "mission_id": "M007",
            "hero_ids": [1, 2, 3, 4, 5, 6],
            "location": "New York",
            "timestamp": "2024-03-15T10:00:00-04:00",  # EDT
            "damage_report": {"structural_damage": 18000, "civilian_casualties": 5, "estimated_cost": 12000000}
            # outcome missing!
        },
        {
            "mission_id": "M008",
            "hero_ids": [5, 8],
            "location": "Mumbai",
            "timestamp": "2024-03-20T13:30:00+05:30",  # IST
            "outcome": "Success",
            "damage_report": {"structural_damage": 2500, "civilian_casualties": 0, "estimated_cost": 800000}
        },
        {
            "mission_id": "M009",
            "hero_ids": [4],
            "location": "New York",
            "timestamp": "2024-04-01T15:00:00+00:00",
            "outcome": "Success",
            "damage_report": {"structural_damage": 22000, "civilian_casualties": 3, "estimated_cost": 13500000}
        },
        {
            "mission_id": "M010",
            "hero_ids": [1, 7],
            "location": "Tokyo",
            "timestamp": "2024-04-10T08:00:00+09:00",
            "outcome": "Success",
            "damage_report": {"structural_damage": 800, "civilian_casualties": 0, "estimated_cost": 300000}
        },
    ]
    
    with open("data/raw/mission_logs.json", "w") as f:
        json.dump(mission_configs, f, indent=2)
    
    print(f"Generated mission_logs.json with {len(mission_configs)} missions")


def generate_biometrics_parquet():
    """Generate biometrics.parquet with high-frequency sensor data"""
    records = []
    
    # Generate data for missions M001-M010
    missions = [
        ("M001", [1, 2, 6], datetime(2024, 1, 15, 14, 30), 120),  # mission_id, hero_ids, start_time, duration_mins
        ("M002", [4, 5], datetime(2024, 1, 20, 9, 15), 180),
        ("M003", [3, 7], datetime(2024, 2, 1, 18, 45), 90),
        ("M004", [1, 3, 5], datetime(2024, 2, 10, 11, 0), 60),
        ("M005", [2, 4, 6], datetime(2024, 2, 15, 16, 30), 240),
        ("M006", [8], datetime(2024, 3, 1, 20, 0), 45),
        ("M007", [1, 2, 3, 4, 5, 6], datetime(2024, 3, 15, 10, 0), 300),
        ("M008", [5, 8], datetime(2024, 3, 20, 13, 30), 75),
        ("M009", [4], datetime(2024, 4, 1, 15, 0), 150),
        ("M010", [1, 7], datetime(2024, 4, 10, 8, 0), 60),
    ]
    
    for mission_id, hero_ids, start_time, duration_mins in missions:
        # Generate readings every 10 seconds for each hero
        num_readings = duration_mins * 6  # 6 readings per minute
        
        for hero_id in hero_ids:
            # Base stats vary by hero
            base_heart_rate = {1: 75, 2: 70, 3: 68, 4: 90, 5: 85, 6: 72, 7: 70, 8: 73}.get(hero_id, 75)
            base_stress = {1: 40, 2: 30, 3: 25, 4: 70, 5: 35, 6: 20, 7: 28, 8: 45}.get(hero_id, 40)
            base_energy = {1: 500, 2: 800, 3: 450, 4: 1200, 5: 1500, 6: 600, 7: 400, 8: 900}.get(hero_id, 500)
            
            for i in range(num_readings):
                timestamp = start_time + timedelta(seconds=i * 10)
                
                # Simulate stress increasing during mission
                stress_multiplier = 1 + (i / num_readings) * 0.5
                
                records.append({
                    "timestamp": timestamp,
                    "hero_id": hero_id,
                    "mission_id": mission_id,
                    "heart_rate": int(base_heart_rate * stress_multiplier + random.randint(-10, 20)),
                    "stress_level": min(100, int(base_stress * stress_multiplier + random.randint(-5, 15))),
                    "energy_output": int(base_energy * (0.8 + random.random() * 0.4))
                })
    
    df = pd.DataFrame(records)
    
    # Write to parquet
    table = pa.Table.from_pandas(df)
    pq.write_table(table, "data/raw/biometrics.parquet")
    
    print(f"Generated biometrics.parquet with {len(df)} high-frequency records")


if __name__ == "__main__":
    print("Operation: Cerebro Restore - Generating Sample Data")
    print("=" * 60)
    
    generate_heroes_csv()
    generate_mission_logs_json()
    generate_biometrics_parquet()
    
    print("=" * 60)
    print("All sample data generated successfully!")
    print("\nData sources:")
    print("  - data/raw/heroes.csv (duplicates and messy formatting)")
    print("  - data/raw/mission_logs.json (nested, missing fields, mixed timezones)")
    print("  - data/raw/biometrics.parquet (high-frequency sensor data)")

