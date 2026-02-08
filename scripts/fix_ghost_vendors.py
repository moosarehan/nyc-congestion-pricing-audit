
import sys
import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

# Add project root to Python path
project_root = Path(__file__).resolve().parents[1]
sys.path.append(str(project_root))

from config import SPARK_APP_NAME, AGGREGATED_DATA_DIR, RAW_DATA_DIR, TAXI_TYPES
from processing.schema_unifier import unify_schema
from processing.ghost_filter import filter_ghost_trips

def setup_spark():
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
        .appName("Fix_Ghost_Vendors")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    return spark

def main():
    spark = setup_spark()
    print("Spark session started.")
    
    dfs = []
    for taxi_type in TAXI_TYPES:
        glob_pattern = f"*{taxi_type}_tripdata*.parquet"
        files = list(RAW_DATA_DIR.glob(glob_pattern))
        file_paths = [str(f.resolve()) for f in files]
        
        if not files: continue
        
        try:
            # We only need 2025 data for the audit report as per requirement
            files_2025 = [p for p in file_paths if "2025" in p]
            if not files_2025: continue
            
            df = spark.read.parquet(*files_2025)
            df = unify_schema(df, taxi_type)
            dfs.append(df)
            print(f"Loaded 2025 {taxi_type}: {df.count()} rows")
        except Exception as e:
            print(f"Error loading {taxi_type}: {e}")

    if not dfs:
        print("No 2025 data loaded.")
        return

    from functools import reduce
    full_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
    
    print("Filtering ghost trips...")
    _, audit_log_df = filter_ghost_trips(full_df)
    
    print("Aggregating Suspicious Vendors...")
    # Suspicious if they have many ghost trips
    ghost_vendors = audit_log_df.groupBy("vendor_id").agg(count("*").alias("count")).orderBy(col("count").desc())
    
    output_path = AGGREGATED_DATA_DIR / "ghost_vendors.csv"
    print(f"Saving to {output_path}...")
    ghost_vendors.limit(10).toPandas().to_csv(output_path, index=False) # Keep top 10 for safety
    print("Done!")

    spark.stop()

if __name__ == "__main__":
    main()
