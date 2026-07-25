import pendulum

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


with DAG(
    dag_id="daily_spark_customer_analysis",
    description="Run PostgreSQL customer analysis on Spark",
    start_date=pendulum.datetime(
        2026,
        7,
        24,
        tz="Europe/Istanbul",
    ),
    schedule="0 16 * * *",
    catchup=False,
    max_active_runs=1,
    tags=[
        "spark",
        "postgresql",
        "customer-analytics",
    ],
) as dag:

    run_customer_analysis = SparkSubmitOperator(
        task_id="run_customer_analysis",

        conn_id="spark_standalone",

        application="/opt/spark/jobs/postgres_city_analysis.py",

        jars=(
            "/opt/spark/custom-jars/"
            "postgresql-42.7.13.jar"
        ),

        name="daily-postgres-customer-analysis",
        deploy_mode="client",
        verbose=True,

        # SparkSubmitOperator'ın doğrudan desteklediği
        # kaynak parametreleri
        total_executor_cores=2,
        executor_cores=1,
        executor_memory="768m",
        driver_memory="768m",

        conf={
            # Driver, Airflow Scheduler container'ında çalışır.
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",

            # Client-mode driver ağ portları
            "spark.driver.port": "7078",
            "spark.blockManager.port": "7079",

            # Spark UI scheduler container'ında açılır.
            "spark.ui.port": "4040",

            # Aynı anda en fazla iki core
            "spark.cores.max": "2",

            # Eski JDBC sürücüsü otomatik seçemezse açıkça belirt.
            "spark.sql.sources.default": "parquet",
        },
    )