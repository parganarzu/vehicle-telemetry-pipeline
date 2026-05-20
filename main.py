from data.generate_data import generate_telemetry
from src.pipeline import main as run_pipeline

if __name__ == "__main__":
    print("Step 1 — Generating synthetic telemetry data...")
    generate_telemetry()

    print("\nStep 2 — Running ETL pipeline...")
    run_pipeline()
