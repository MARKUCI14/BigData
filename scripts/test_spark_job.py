"""
Test Spark Job
Verifies the Spark cluster can read CSVs and write/read Parquet files.
Usage (inside the spark-master container, see config/spark-config.md):
    spark-submit --master spark://spark-master:7077 /opt/spark/app/scripts/test_spark_job.py

The master comes from spark-submit, so the printed master shows whether the job really
ran on the cluster ("spark://...") or locally ("local[*]"). Connector packages are
configured once in config/spark-defaults.conf and are not needed by this job.
"""

import os
import sys
from pyspark.sql import SparkSession


def main():
    """Write a small CSV and Parquet round trip through Spark and print the Spark version, master and results."""
    # Create Spark session
    spark = SparkSession.builder.appName("TestSparkJob").getOrCreate()

    print("=" * 60)
    print("Spark Session created successfully")
    print(f"  Spark Version: {spark.version}")
    print(f"  App Name: {spark.sparkContext.appName}")
    print(f"  Master: {spark.sparkContext.master}")
    print("=" * 60)

    # One data directory for both reading and writing. Use DATA_DIR if set, otherwise the
    # directory mounted in the Spark containers, otherwise ./data when run from the repo.
    # A relative path inside a container would point at the container's own working
    # directory instead of the mounted data/ folder.
    default_dir = "/opt/spark/app/data" if os.path.isdir("/opt/spark/app/data") else "data"
    data_dir = os.getenv("DATA_DIR", default_dir)
    csv_path = os.path.join(data_dir, "raw", "Parnassius_obs_cleaned.csv")
    test_dir = os.path.join(data_dir, "bronze", "test")

    # --- Test 1: Read CSV ---
    print("\n--- Test 1: Read CSV ---")

    try:
        df = spark.read.csv(csv_path, header=True, inferSchema=True)
        print(f"CSV loaded: {csv_path}")
        print(f"Row count: {df.count()}")
        print("Schema:")
        df.printSchema()
        df.show(5, truncate=False)
    except Exception as e:
        print(f"ERROR reading CSV: {e}")
        spark.stop()
        sys.exit(1)

    # --- Test 2: Write Parquet ---
    print("\n--- Test 2: Write Parquet ---")
    try:
        df.write.mode("overwrite").parquet(test_dir)
        print(f"Parquet written to: {test_dir}")
    except Exception as e:
        print(f"ERROR writing Parquet: {e}")
        spark.stop()
        sys.exit(1)

    # --- Test 3: Read Parquet ---
    print("\n--- Test 3: Read Parquet ---")
    try:
        df_parquet = spark.read.parquet(test_dir)
        print(f"Parquet read from: {test_dir}")
        print(f"Row count: {df_parquet.count()}")
        df_parquet.show(5, truncate=False)
    except Exception as e:
        print(f"ERROR reading Parquet: {e}")
        spark.stop()
        sys.exit(1)

    print("\n" + "=" * 60)
    print("All tests passed!")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
