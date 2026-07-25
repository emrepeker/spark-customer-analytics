import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    spark_partition_id,
)


spark = (
    SparkSession.builder
    .appName("spark-shuffle-lab")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    # Join sırasında Broadcast Join'i kapatıyoruz.
    # Böylece join'in oluşturduğu Shuffle'ı görebileceğiz.
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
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
    .option("password", os.environ["POSTGRES_PASSWORD"])
    .option("driver", "org.postgresql.Driver")
    .option("partitionColumn", "customer_id")
    .option("lowerBound", "1")
    .option("upperBound", "100001")
    .option("numPartitions", "4")
    .option("fetchsize", "10000")
    .load()
)


# Veriyi bellekte saklayarak her deneyde PostgreSQL'in
# yeniden okunmasını engelliyoruz.
customers_df.cache()

spark.sparkContext.setJobGroup(
    "00-cache",
    "Materialize JDBC customer cache",
)

customer_count = customers_df.count()

print("Cached customer count:", customer_count)


# --------------------------------------------------
# DENEY 1: Narrow transformation
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "01-filter",
    "Narrow transformation: filter active customers",
)

active_count = (
    customers_df
    .filter(col("customer_status") == "ACTIVE")
    .count()
)

print("Active customer count:", active_count)


# --------------------------------------------------
# DENEY 2: groupBy
# Wide transformation ve Shuffle
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "02-groupby",
    "Wide transformation: groupBy city",
)

city_summary_df = (
    customers_df
    .groupBy("city")
    .agg(
        count("*").alias("customer_count"),
        avg("monthly_income").alias("average_income"),
    )
)

city_summary_df.show(truncate=False)


# --------------------------------------------------
# DENEY 3: distinct
# Wide transformation ve Shuffle
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "03-distinct",
    "Wide transformation: distinct city and segment",
)

distinct_city_segment_df = (
    customers_df
    .select(
        "city",
        "segment",
    )
    .distinct()
)

print(
    "Distinct city-segment combinations:",
    distinct_city_segment_df.count(),
)


# --------------------------------------------------
# DENEY 4: repartition
# Full veri yeniden dağıtılır.
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "04-repartition",
    "Wide transformation: repartition by city",
)

customers_by_city_df = (
    customers_df
    .repartition(
        4,
        "city",
    )
    .withColumn(
        "spark_partition_id",
        spark_partition_id(),
    )
)

partition_distribution = (
    customers_by_city_df
    .groupBy(
        "spark_partition_id",
        "city",
    )
    .count()
    .orderBy(
        "spark_partition_id",
        "city",
    )
)

partition_distribution.show(
    100,
    truncate=False,
)


# --------------------------------------------------
# DENEY 5: join
# Broadcast kapalı olduğu için Shuffle Join beklenir.
# --------------------------------------------------

segment_rows = [
    ("MASS", 1.00),
    ("AFFLUENT", 1.10),
    ("PREMIUM", 1.25),
]

segment_multiplier_df = spark.createDataFrame(
    segment_rows,
    [
        "segment",
        "income_multiplier",
    ],
)

spark.sparkContext.setJobGroup(
    "05-join",
    "Wide transformation: shuffle join by segment",
)

enriched_customers_df = (
    customers_df
    .join(
        segment_multiplier_df,
        on="segment",
        how="left",
    )
    .withColumn(
        "adjusted_income",
        col("monthly_income")
        * col("income_multiplier"),
    )
)

print(
    "Joined customer count:",
    enriched_customers_df.count(),
)


print("Shuffle lab completed.")
print("Spark UI: http://localhost:4040")
print("Application will remain active for 1800 seconds.")

time.sleep(1800)

customers_df.unpersist()
spark.stop()