
import sys
import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, year, month, to_date, hour, dayofweek, avg

# Add project root to Python path
project_root = Path(__file__).resolve().parents[1]
sys.path.append(str(project_root))

from config import SPARK_APP_NAME, AGGREGATED_DATA_DIR, RAW_DATA_DIR, TAXI_TYPES
from processing.schema_unifier import unify_schema
from processing.ghost_filter import filter_ghost_trips
from processing.aggregations import agg_velocity_heatmap
from analysis.congestion_analysis import get_congestion_zone_ids, mark_congestion_zone

def setup_spark():
    # ... (Copied setup from pipeline.py roughly, or just simplified)
    # We will reuse the one from pipeline.py logic effectively by invoking SparkSession.builder
    # But since we can't import main's setup_spark easily, I'll replicate the core parts.
    
    base_path = project_root / "assignment01" # assuming we are in scripts/
    warehouse_dir = base_path / "data" / "warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    
    # JAVA setup (Crucial)
    possible_java = [
        r"C:\Program Files\Eclipse Adoptium\jdk-17.0.18.8-hotspot",
        r"C:\Program Files\Eclipse Adoptium\jdk-17.0.13.11-hotspot",
        r"C:\Program Files\Java\jdk-17",
        r"C:\Program Files\Java\jdk-11"
    ]
    for p in possible_java:
        if Path(p).exists():
            os.environ["JAVA_HOME"] = p
            os.environ["PATH"] = p + r"\bin;" + os.environ.get("PATH", "")
            break

    spark = (
        SparkSession.builder
        .appName("Fix_Velocity_Heatmap")
        .master("local[*]")
        .config("spark.driver.memory", "4g") # Slightly less to be safe? Or 6g if we think it helps.
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config("spark.hadoop.fs.permissions.umask-mode", "022")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .getOrCreate()
    )
    return spark

def main():
    spark = setup_spark()
    print("Spark session started.")
    
    # LOAD DATA
    dfs = []
    for taxi_type in TAXI_TYPES:
        glob_pattern = f"*{taxi_type}_tripdata*.parquet"
        files = list(RAW_DATA_DIR.glob(glob_pattern))
        file_paths = [str(f.resolve()) for f in files]
        
        if not files: continue
        
        try:
            df = spark.read.parquet(*file_paths)
            df = unify_schema(df, taxi_type)
            dfs.append(df)
            print(f"Loaded {taxi_type}: {df.count()} rows")
        except Exception as e:
            print(f"Error loading {taxi_type}: {e}")

    if not dfs:
        print("No data loaded.")
        return

    from functools import reduce
    full_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
    
    # SAMPLING FOR SPEED (20% is enough for avg speed heatmap)
    print("Sampling 20% of data for speed...")
    full_df = full_df.sample(withReplacement=False, fraction=0.2, seed=42)

    
    # FILTER GHOST TRIPS
    print("Filtering ghost trips...")
    clean_df, _ = filter_ghost_trips(full_df)
    
    # MARK ZONES
    print("Marking zones...")
    zone_ids = get_congestion_zone_ids()
    clean_df = mark_congestion_zone(clean_df, zone_ids)
    
    # AGGREGATE
    print("Aggregating velocity heatmap...")
    # Verify inside_zone exists
    if "inside_zone" not in clean_df.columns:
        print("ERROR: inside_zone column missing!")
        return

    vel = agg_velocity_heatmap(clean_df)
    
    if vel is not None:
        output_path = AGGREGATED_DATA_DIR / "velocity_heatmap.csv"
        print(f"Saving to {output_path}...")
        vel.toPandas().to_csv(output_path, index=False)
        print("Done!")
    else:
        print("Aggregation returned None.")

    spark.stop()

if __name__ == "__main__":
    main()
