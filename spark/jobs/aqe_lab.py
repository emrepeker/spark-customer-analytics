import os
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    count,
    sum as spark_sum,
)


spark = (
    SparkSession.builder
    .appName("spark-aqe-lab")
    # Bilerek yüksek bir başlangıç değeri kullanıyoruz.
    .config("spark.sql.shuffle.partitions", "40")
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


# İki deneyde de aynı JDBC verisini kullanacağız.
customers_df.persist(
    StorageLevel.MEMORY_AND_DISK
)

spark.sparkContext.setJobGroup(
    "00-cache-customers",
    "Materialize customer cache",
)

customers_df.count()


def create_summary(dataframe):
    return (
        dataframe
        .groupBy(
            "city",
            "segment",
        )
        .agg(
            count("*").alias("customer_count"),
            spark_sum("monthly_income").alias(
                "total_income"
            ),
            avg("monthly_income").alias(
                "average_income"
            ),
        )
        .orderBy(
            "city",
            "segment",
        )
    )


# --------------------------------------------------
# DENEY 1: AQE kapalı
# --------------------------------------------------

spark.conf.set(
    "spark.sql.adaptive.enabled",
    "false",
)

spark.conf.set(
    "spark.sql.shuffle.partitions",
    "40",
)


without_aqe_df = create_summary(
    customers_df
)


print("\nAQE disabled plan:")

without_aqe_df.explain(
    mode="formatted",
)


spark.sparkContext.setJobGroup(
    "01-aqe-disabled",
    "Aggregation with AQE disabled",
)

start_time = time.perf_counter()

without_aqe_result = (
    without_aqe_df.collect()
)

without_aqe_duration = (
    time.perf_counter() - start_time
)


print("\nAQE disabled results:")

for row in without_aqe_result:
    print(row)


print(
    "AQE disabled duration:",
    round(without_aqe_duration, 3),
    "seconds",
)


# --------------------------------------------------
# DENEY 2: AQE açık
# --------------------------------------------------

spark.conf.set(
    "spark.sql.adaptive.enabled",
    "true",
)

spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.enabled",
    "true",
)

# Spark'ın hedef partition büyüklüğünü dikkate almasını sağlar.
spark.conf.set(
    "spark.sql.sql.adaptive.coalescePartitions.parallelismFirst",
    "false",
)

# Laboratuvar verisi küçük olduğu için hedefi düşük tutuyoruz.
spark.conf.set(
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "256k",
)

spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.minPartitionSize",
    "64k",
)

spark.conf.set(
    "spark.sql.shuffle.partitions",
    "40",
)


with_aqe_df = create_summary(
    customers_df
)


print("\nAQE enabled initial plan:")

with_aqe_df.explain(
    mode="formatted",
)


spark.sparkContext.setJobGroup(
    "02-aqe-enabled",
    "Aggregation with AQE enabled",
)

start_time = time.perf_counter()

with_aqe_result = (
    with_aqe_df.collect()
)

with_aqe_duration = (
    time.perf_counter() - start_time
)


print("\nAQE enabled results:")

for row in with_aqe_result:
    print(row)


print(
    "AQE enabled duration:",
    round(with_aqe_duration, 3),
    "seconds",
)


# Action tamamlandıktan sonra final adaptive planı yazdır.
print("\nAQE enabled final plan:")

with_aqe_df.explain(
    mode="formatted",
)


print("\nComparison:")

print(
    "Without AQE:",
    len(without_aqe_result),
    "result rows,",
    round(without_aqe_duration, 3),
    "seconds",
)

print(
    "With AQE:",
    len(with_aqe_result),
    "result rows,",
    round(with_aqe_duration, 3),
    "seconds",
)


print("\nAQE lab completed.")
print("Spark UI: http://localhost:4040")
print("Application will remain active for 180 seconds.")

time.sleep(1800)


customers_df.unpersist(
    blocking=True
)

spark.stop()