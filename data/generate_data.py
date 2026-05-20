"""
Simulates raw vehicle telemetry data — mimics real-world messy sensor logs.
Intentionally includes nulls, duplicates and outliers for pipeline to handle.
"""

import pandas as pd
import random
from datetime import datetime, timedelta

VEHICLE_IDS = [f"VHC_{str(i).zfill(3)}" for i in range(1, 21)]
CHANNELS = ["engine_temp", "battery_voltage", "speed_kmh", "fuel_level", "rpm"]

def generate_telemetry(num_records=5000, output_path="data/raw_telemetry.csv"):
    random.seed(42)
    records = []
    base_time = datetime(2024, 1, 1, 0, 0, 0)

    for i in range(num_records):
        vehicle_id = random.choice(VEHICLE_IDS)
        channel    = random.choice(CHANNELS)
        timestamp  = base_time + timedelta(seconds=i * 2)

        # Realistic value ranges per channel
        value_map = {
            "engine_temp":     random.uniform(70, 110),
            "battery_voltage": random.uniform(11.5, 14.8),
            "speed_kmh":       random.uniform(0, 180),
            "fuel_level":      random.uniform(0, 100),
            "rpm":             random.uniform(700, 6500),
        }
        value = value_map[channel]

        # Inject anomalies (10% of records)
        anomaly = random.random()
        if anomaly < 0.04:
            value = None                          # missing sensor read
        elif anomaly < 0.07:
            value = value * 10                    # outlier spike
        elif anomaly < 0.10:
            records.append({                      # duplicate record
                "vehicle_id": vehicle_id,
                "timestamp":  timestamp.isoformat(),
                "channel":    channel,
                "value":      value,
                "unit":       "n/a",
            })

        records.append({
            "vehicle_id": vehicle_id,
            "timestamp":  timestamp.isoformat(),
            "channel":    channel,
            "value":      value,
            "unit":       "n/a",
        })

    df = pd.DataFrame(records)
    df.to_csv(output_path, index=False)
    print(f"Generated {len(df)} records -> {output_path}")
    print(f"  Nulls   : {df['value'].isna().sum()}")
    print(f"  Records : {len(df)}")

if __name__ == "__main__":
    generate_telemetry()
