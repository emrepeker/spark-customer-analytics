import os 
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count

)

spark = (
    SparkSession.builder
    .appName("spark-cache-persist-lab")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled","false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


jdbc_url = (
    f"jdbc:postgresql://"
    f"{os.environ['POSTGRES_HOST']}:"
    f"{os.environ['POSTGRES_PORT']}/"
    f"{os.environ['POSTGRES_DB']}"
)

def read_customers():
    return (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "source.customers")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("partitionColumn", "customer_id")
        .option("lowerBound", "1")
        .option("upperBound", "100001")
        .option("numPartitions", "4")
        .option("fetchsize", "10000")
        .load()
    )

def run_analysis(dataframe):
    return (
        dataframe
        .filter(
            col("customer_status") == "ACTIVE"
        )
        .groupBy(
            "city",
            "segment",
        )
        .agg(
            count("*").alias("customer_count"),
            avg("monthly_income").alias("average_income"),
        )
    )

customers_without_cache_df = read_customers()

spark.sparkContext.setJobGroup(
    "01-no-cache-first-action",
    "Without cache: first JDBC read"
)

start_time =time.perf_counter()

first_count = customers_without_cache_df.count()

first_duration = time.perf_counter() - start_time

print(
    "Without cache - first count:",
    first_count,
    "duration:",
    round(first_duration, 3),
    "seconds",
)

spark.sparkContext.setJobGroup(
    "02-no-cache-second-action",
    "Without cache: second JDBC read"
)

start_time = time.perf_counter()

run_analysis(customers_without_cache_df).show(100,truncate=False)

second_duration= time.perf_counter() - start_time

print(
    "Without cache - analysis duration:",
    round(second_duration, 3),
    "seconds",
)

# --------------------------------------------------
# DENEY 2: cache()
# --------------------------------------------------

customer_cached_df = read_customers()
# Hemen cache atılmaz action lazım
customer_cached_df.cache()

print(
    "Storage Level after cache():",
    customer_cached_df.storageLevel
)

spark.sparkContext.setJobGroup(
    "03-cache-materilaztion",
    "Cache: materalize JDBC data"
)

start_time = time.perf_counter()

cached_count = customer_cached_df.count()

materialization_duration = time.perf_counter() - start_time

print(
    "Cache materialization count:",
    cached_count,
    "duration:",
    round(materialization_duration, 3),
    "seconds",
)

spark.sparkContext.setJobGroup(
    "04-read-from-cache",
    "Cache: analysis from memory "
)

start_time = time.perf_counter()

run_analysis(customer_cached_df).show(100,truncate=False)

cached_analysis_duration = time.perf_counter() - start_time

print(
    "Cached analysis duration:",
    round(cached_analysis_duration, 3),
    "seconds",
)

# --------------------------------------------------
# DENEY 3: unpersist()
# --------------------------------------------------

customer_cached_df.unpersist(blocking=True)

print(
    "Storage level after unpersist():",
    customer_cached_df.storageLevel
)

spark.sparkContext.setJobGroup(
    "05-after-unpersist",
    "After unpersist: JDBC is read again"
)

start_time = time.perf_counter()

count_after_unpersist = customer_cached_df.count()

after_unpersist_duration = time.perf_counter() - start_time

print(
    "Count after unpersist:",
    count_after_unpersist,
    "duration:",
    round(after_unpersist_duration, 3),
    "seconds",
)

# --------------------------------------------------
# DENEY 4: MEMORY_AND_DISK
# --------------------------------------------------

customer_persisted_df = read_customers()

customer_persisted_df.persist(
    StorageLevel.MEMORY_AND_DISK
)

spark.sparkContext.setJobGroup(
    "06-memory-and-disk-materialzation",
    "Persist with MEMORY_AND_DISK"
)

customer_persisted_df.count()

print(
    "MEMORY_AND_DISK storage level:",
    customer_persisted_df.storageLevel
)

spark.sparkContext.setJobGroup(
    "07-memory-and-disk-analysis",
    "Analysis from MEMORY_AND_DISK persistence"
)

run_analysis(customer_persisted_df).show(100,truncate=False)

print("Cache and persist lab completed.")
print("Spark UI: http://localhost:4040")
print("Application will remain active for 180 seconds.")

time.sleep(180)

customer_persisted_df.unpersist(
    blocking=True
)

spark.stop()