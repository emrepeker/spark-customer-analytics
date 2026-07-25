import os 
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    broadcast,
    col
)

spark = (
    SparkSession.builder
    .appName("spark-broadcast-join-lab")
    .config("spark.sql.shuffle.partitions","4")
    .config("spark.sql.adaptive.enabled", "false")
    # Otomatik broadcast'i kapatıyoruz
    # İlk deneyde Shuffle Join görmek istiyoruz
    .config("spark.sql.autoBroadcasrJoinThreshold","-1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


jdbc_url = (
    f"jdbc:postgresql://"
    f"{os.environ['POSTGRES_HOST']}:"
    f"{os.environ['POSTGRES_PORT']}/"
    f"{os.environ['POSTGRES_DB']}"
)

customers_df = (
    spark.read
    .format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "source.customers")
    .option("user", os.environ["POSTGRES_USER"])
    .option(
        "password",
        os.environ["POSTGRES_PASSWORD"],
    )
    .option(
        "driver",
        "org.postgresql.Driver",
    )
    .option(
        "partitionColumn",
        "customer_id",
    )
    .option("lowerBound", "1")
    .option("upperBound", "100001")
    .option("numPartitions", "4")
    .option("fetchsize", "10000")
    .load()
)

# JDBC verisini iki deneyde tekrar kullanacağız

customers_df.persist(
    StorageLevel.MEMORY_AND_DISK
)

spark.sparkContext.setJobGroup(
    "00-cache-customers",
    "Materialize customer cache"
)

customers_df.count()

# Küçük dimesion/lookup tablosu

segment_rows = [
    ("MASS", 1.00),
    ("AFFLUENT", 1.10),
    ("PREMIUM", 1.25),
]
segment_multiplier_df = (
    spark.createDataFrame(
        segment_rows,
        [
            "segment",
            "income_multiplier",
        ],
    )
    # Deneyin okunmasını kolaylaştırmak için
    # küçük tabloyu tek partition yapıyoruz.
    .coalesce(1)
)

# --------------------------------------------------
# DENEY 1: Normal Shuffle Join
# --------------------------------------------------

shuffle_join_df = (
    customers_df
    .join(
        segment_multiplier_df,
        on="segment",
        how="left"
    )
    .withColumn(
        "adjusted_income",
        col("monthly_income")
        * col("income_multiplier")
    )
)
print("\nNormal Shuffle Join execution plan:")

shuffle_join_df.explain(
    mode="formatted",
)

spark.sparkContext.setJobGroup(
    "01-shuffle-join",
    "Sort-Merge Shuffle Join",
)

start_time = time.perf_counter()
shuffle_join_count = (
    shuffle_join_df
    .filter(
        col("adjusted_income").isNotNull()
    )
    .count()
)

shuffle_join_duration = (
    time.perf_counter() - start_time
)

print(
    "Shuffle join count:",
    shuffle_join_count,
)

print(
    "Shuffle join duration:",
    round(shuffle_join_duration, 3),
    "seconds",
)

# --------------------------------------------------
# DENEY 2: Broadcast Join
# --------------------------------------------------

broadcast_join_df = (
    customers_df
    .join(
        broadcast(segment_multiplier_df),
        on="segment",
        how="left"
    )
    .withColumn(
        "adjusted_income",
        col("monthly_income")
        * col("income_multiplier")
    )
)

print("\nBroadcast Join execution plan:")

broadcast_join_df.explain(
    mode="formatted",
)


spark.sparkContext.setJobGroup(
    "02-broadcast-join",
    "Broadcast Hash Join",
)

start_time = time.perf_counter()

broadcast_join_count = (
    broadcast_join_df
    .filter(
        col("adjusted_income").isNotNull()
    )
    .count()
)

broadcast_join_duration = (
    time.perf_counter() - start_time
)

print(
    "Broadcast join count:",
    broadcast_join_count,
)

print(
    "Broadcast join duration:",
    round(broadcast_join_duration, 3),
    "seconds",
)


print("\nResults:")

print(
    "Shuffle join:",
    shuffle_join_count,
    "rows,",
    round(shuffle_join_duration, 3),
    "seconds",
)

print(
    "Broadcast join:",
    broadcast_join_count,
    "rows,",
    round(broadcast_join_duration, 3),
    "seconds",
)
print("\nBroadcast Join lab completed.")
print("Spark UI: http://localhost:4040")
print("Application will remain active for 180 seconds.")

time.sleep(1800)

customers_df.unpersist(
    blocking=True
)

spark.stop()