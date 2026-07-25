import os
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


spark = (
    SparkSession.builder
    .appName("spark-aqe-dynamic-join-lab")

    # Join sırasında başlangıçta 8 shuffle partition oluşturulsun.
    .config(
        "spark.sql.shuffle.partitions",
        "8",
    )

    # Adaptive Query Execution açık.
    .config(
        "spark.sql.adaptive.enabled",
        "true",
    )

    # Sorgu planlanırken otomatik broadcast kapalı.
    # Böylece başlangıç planında SortMergeJoin görmeyi amaçlıyoruz.
    .config(
        "spark.sql.autoBroadcastJoinThreshold",
        "-1",
    )

    # AQE çalışma sırasında gerçek veri boyutunu gördüğünde
    # 10 MB altındaki tarafı broadcast olarak değerlendirebilir.
    .config(
        "spark.sql.adaptive.autoBroadcastJoinThreshold",
        "10MB",
    )

    # AQE'nin shuffle partition'larını birleştirmesine izin verir.
    .config(
        "spark.sql.adaptive.coalescePartitions.enabled",
        "true",
    )

    # Join stratejisi değişirse uygun shuffle blokları
    # executor tarafından yerel olarak okunabilir.
    .config(
        "spark.sql.adaptive.localShuffleReader.enabled",
        "true",
    )

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# PostgreSQL JDBC bağlantısı
# --------------------------------------------------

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


# --------------------------------------------------
# JDBC verisini cache'e alma
# --------------------------------------------------

customers_df.persist(
    StorageLevel.MEMORY_AND_DISK
)

spark.sparkContext.setJobGroup(
    "00-cache-customers",
    "Materialize customer cache",
)

customer_count = customers_df.count()

print(
    "\nCustomer cache materialized:",
    customer_count,
    "rows",
)


# --------------------------------------------------
# Küçük dimension / lookup tablosu
# --------------------------------------------------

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

    # Küçük tabloyu tek partition yapıyoruz.
    .coalesce(1)
)


print(
    "Segment lookup partition count:",
    segment_multiplier_df.rdd.getNumPartitions(),
)


# --------------------------------------------------
# AQE Dynamic Join Selection
# --------------------------------------------------
#
# Burada broadcast() fonksiyonunu açıkça kullanmıyoruz.
#
# Beklenen:
# Başlangıç planı -> SortMergeJoin
# Final AQE planı -> BroadcastHashJoin
# --------------------------------------------------

dynamic_join_df = (
    customers_df
    .join(
        segment_multiplier_df,
        on="segment",
        how="inner",
    )
    .withColumn(
        "adjusted_income",
        col("monthly_income")
        * col("income_multiplier"),
    )
)


# Join sonucunu aggregation ile kullanıyoruz.
# Böylece sorgunun gerçekten tamamen çalışmasını sağlıyoruz.

summary_df = (
    dynamic_join_df
    .groupBy("segment")
    .count()
    .orderBy("segment")
)


# --------------------------------------------------
# Action öncesi başlangıç planı
# --------------------------------------------------

print("\nInitial execution plan:")
print("-" * 80)

summary_df.explain(
    mode="formatted",
)


# --------------------------------------------------
# Sorguyu çalıştır
# --------------------------------------------------

spark.sparkContext.setJobGroup(
    "01-aqe-dynamic-join",
    "AQE dynamic join selection",
)

start_time = time.perf_counter()

result = summary_df.collect()

duration = time.perf_counter() - start_time


# --------------------------------------------------
# Sonuçlar
# --------------------------------------------------

print("\nResults:")
print("-" * 80)

for row in result:
    print(row)


print(
    "\nResult row count:",
    len(result),
)

print(
    "Duration:",
    round(duration, 3),
    "seconds",
)


# --------------------------------------------------
# Action sonrası final adaptive plan
# --------------------------------------------------

print("\nFinal adaptive execution plan:")
print("-" * 80)

summary_df.explain(
    mode="formatted",
)


# PySpark tarafında final fiziksel planı ayrıca yazdırıyoruz.
print("\nExecuted physical plan:")
print("-" * 80)

print(
    summary_df
    ._jdf
    .queryExecution()
    .executedPlan()
    .toString()
)


print("\nAQE Dynamic Join lab completed.")
print("Spark UI: http://localhost:4040")
print("Application will remain active for 1800 seconds (30 minutes).")


# Spark UI'ı inceleyebilmek için uygulamayı açık tut.
time.sleep(1800)


customers_df.unpersist(
    blocking=True,
)

spark.stop()