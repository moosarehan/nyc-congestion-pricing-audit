
from pyspark.sql import SparkSession
from pathlib import Path
import sys

# Windows Hadoop fix
import os
os.environ["HADOOP_HOME"] = "C:/hadoop"

def main():
    spark = SparkSession.builder \
        .appName("SchemaCheck") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    base_dir = Path("data/raw")
    yellow_file = next(base_dir.glob("*yellow_tripdata*.parquet"), None)
    green_file = next(base_dir.glob("*green_tripdata*.parquet"), None)
    
    if yellow_file:
        print(f"\n--- Yellow Taxi Schema ({yellow_file.name}) ---")
        df_y = spark.read.parquet(str(yellow_file))
        df_y.printSchema()
        
    if green_file:
        print(f"\n--- Green Taxi Schema ({green_file.name}) ---")
        df_g = spark.read.parquet(str(green_file))
        df_g.printSchema()
        
    spark.stop()

if __name__ == "__main__":
    main()
