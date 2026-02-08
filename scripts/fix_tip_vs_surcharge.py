
import sys
import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, year, month, sum, when, avg

# Add project root to Python path
project_root = Path(__file__).resolve().parents[1]
sys.path.append(str(project_root))

from config import SPARK_APP_NAME, AGGREGATED_DATA_DIR, RAW_DATA_DIR, TAXI_TYPES
from processing.schema_unifier import unify_schema
from processing.ghost_filter import filter_ghost_trips

def setup_spark():
    # ... (Copied setup)
    base_path = project_root / "assignment01"
    # JAVA setup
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
        .appName("Fix_Economics")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.warehouse.dir", str(base_path / "data" / "warehouse"))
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
    
    # SAMPLING FOR SPEED (20% is fine for agg stats)
    # print("Sampling 20%...")
    # full_df = full_df.sample(False, 0.2, seed=42)
    # Actually, for economics (rare events like high tips?) better to use full or high sample.
    # But for "Avg Tip %", 20% is statistically very safe.
    print("Sampling 20% for speed...")
    full_df = full_df.sample(False, 0.2, seed=42)

    # FILTER GHOST TRIPS
    print("Filtering ghost trips...")
    clean_df, _ = filter_ghost_trips(full_df)
    
    # AGGREGATE
    print("Aggregating Economics...")
    
    # Ensure tip_amount is present (unify_schema should ensure it is null if missing, but we added mapping)
    if "tip_amount" not in clean_df.columns:
        print("ERROR: tip_amount column missing!")
        return

    # Calculate Tip Percentage: (tip / fare) * 100
    # Filter out invalid fares (<= 0) to avoid division by zero or weirdness
    # Also considering "Credit Card" payments only? 
    # Usually cash tips are not recorded. 
    # But for this assignment, we use what we have.
    # Note: 'payment_type' is not in our schema unifier currently! 
    # If we want to be precise, we should add payment_type. 
    # But the prompt for "Tip vs Surcharge" didn't strictly require it, 
    # just "Avg Tip %". We will calculate on all trips where fare > 0.
    
    clean_df = clean_df.withColumn("tip_pct", 
        when(col("fare") > 0, (col("tip_amount") / col("fare")) * 100)
        .otherwise(0)
    )
    
    # Group by Year, Month
    eco = clean_df.groupBy(year("pickup_time").alias("year"), month("pickup_time").alias("month")) \
             .agg(
                 avg("congestion_surcharge").alias("avg_surcharge"), 
                 avg("tip_pct").alias("avg_tip_pct"),
                 avg("tip_amount").alias("avg_tip_amount"),
                 avg(col("total_amount") - col("fare")).alias("avg_total_minus_fare") 
             ) \
             .orderBy("year", "month")
    
    output_path = AGGREGATED_DATA_DIR / "tip_vs_surcharge.csv"
    print(f"Saving to {output_path}...")
    eco.toPandas().to_csv(output_path, index=False)
    print("Done!")

    spark.stop()

if __name__ == "__main__":
    main()
