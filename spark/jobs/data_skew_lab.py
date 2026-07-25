import os
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    count,
    lit,
    pmod,
    spark_partition_id,
    sum as spark_sum,
    xxhash64,
)


spark = (
    SparkSession.builder
    .appName("spark-data-skew-lab")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "false")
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


# Bellek yetmezse partition verilerinin diske taşmasına izin verir.
customers_df.persist(
    StorageLevel.MEMORY_AND_DISK
)

customers_df.count()


# --------------------------------------------------
# DENEY 1: Şehre göre partition
# İstanbul tek partition'da yığılacak.
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "01-skewed-partitioning",
    "Skewed repartition by city",
)

skewed_df = (
    customers_df
    .repartition(
        8,
        "city",
    )
    .withColumn(
        "partition_id",
        spark_partition_id()
    )
)


skewed_distribution_df = (
    skewed_df
    .groupBy(
        "partition_id",
        "city",
    )
    .count()
    .orderBy(
        "partition_id",
        "city",
    )
)


print("Distribution before salting:")

skewed_distribution_df.show(
    100,
    truncate=False,
)


# Her partition'daki toplam kayıt sayısını göster.
skewed_partition_totals_df = (
    skewed_df
    .groupBy("partition_id")
    .count()
    .orderBy("partition_id")
)


print("Partition totals before salting:")

skewed_partition_totals_df.show(
    100,
    truncate=False,
)


# --------------------------------------------------
# DENEY 2: Salting
# Sadece İstanbul anahtarını 8 alt anahtara ayır.
# --------------------------------------------------

salt_bucket_count = 8

salted_df = (
    customers_df
    .withColumn(
        "salt",
        pmod(
            xxhash64("customer_id"),
            lit(salt_bucket_count),
        ),
    )
    .withColumn(
        "city_salt",
        concat_ws(
            "_",
            col("city"),
            col("salt"),
        ),
    )
    .repartition(
        8,
        "city_salt",
    )
    .withColumn(
        "partition_id",
        spark_partition_id(),
    )
)


salted_distribution_df = (
    salted_df
    .groupBy(
        "partition_id",
        "city",
        "salt",
    )
    .count()
    .orderBy(
        "partition_id",
        "city",
        "salt",
    )
)


print("Distribution after salting:")

salted_distribution_df.show(
    200,
    truncate=False,
)


salted_partition_totals_df = (
    salted_df
    .groupBy("partition_id")
    .count()
    .orderBy("partition_id")
)


print("Partition totals after salting:")

salted_partition_totals_df.show(
    100,
    truncate=False,
)


# --------------------------------------------------
# DENEY 3: İki aşamalı aggregation
# Salting sonrası doğru şehir toplamını tekrar oluştur.
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "03-salted-aggregation",
    "Two-stage salted city aggregation",
)


# Birinci aggregation: city + salt
partial_summary_df = (
    customers_df
    .withColumn(
        "salt",
        pmod(
            xxhash64("customer_id"),
            lit(salt_bucket_count),
        ),
    )
    .groupBy(
        "city",
        "salt",
    )
    .agg(
        count("*").alias("partial_customer_count"),
        spark_sum("monthly_income").alias(
            "partial_total_income"
        ),
    )
)


# İkinci aggregation: salt kaldırılır, şehir toplamları birleştirilir.
final_summary_df = (
    partial_summary_df
    .groupBy("city")
    .agg(
        spark_sum("partial_customer_count").alias(
            "customer_count"
        ),
        spark_sum("partial_total_income").alias(
            "total_income"
        ),
    )
    .orderBy(
        col("customer_count").desc(),
    )
)


print("Final result after two-stage aggregation:")

final_summary_df.show(
    truncate=False,
)


print("Data skew lab completed.")
print("Spark UI: http://localhost:4040")
print("Application will remain active for 180 seconds.")

time.sleep(1800)

customers_df.unpersist()
spark.stop()