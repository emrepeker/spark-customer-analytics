# Spark Customer Analytics

Bu proje, Apache Spark, PostgreSQL ve Apache Airflow birlikte kullanılarak müşteri analitiği iş akışlarının Docker üzerinde çalıştırılmasını amaçlar.

## Proje Amacı

- Spark üzerinde PostgreSQL verisini okuma ve analiz etme
- Airflow ile günlük analiz DAG'larını otomatik çalıştırma
- Spark laboratuvar örnekleriyle shuffle, cache/persist, AQE ve broadcast join kavramlarını görme

## İçerik

- Spark Master + 2 Worker
- PostgreSQL kaynak veritabanı
- Airflow Webserver + Scheduler
- Örnek Spark job'ları
- Günlük çalışan Airflow DAG'i

## Kurulum

1. Projeyi klonlayın:
   ```bash
   git clone https://github.com/emrepeker/spark-customer-analytics.git
   cd spark-customer-analytics
   ```

2. Ortamı başlatın:
   ```bash
   docker compose up -d --build
   ```

3. Servisleri kontrol edin:
   ```bash
   docker compose ps
   ```

## Erişim Noktaları

- Airflow UI: http://localhost:8081
- Spark Master UI: http://localhost:9090
- PostgreSQL: localhost:5435

## Ana Bileşenler

### Airflow

- DAG: airflow/dags/daily_spark_customer_analysis.py
- Günlük çalışan Spark submit işi

### Spark Job'ları

- spark/jobs/postgres_city_analysis.py: PostgreSQL müşteri analizi
- spark/jobs/first_cluster_job.py: İlk Spark cluster örneği
- spark/jobs/shuffle_lab.py: Shuffle davranışı
- spark/jobs/cache_persist_lab.py: Cache / persist örneği
- spark/jobs/broadcast_join_lab.py: Broadcast join örneği
- spark/jobs/aqe_lab.py: AQE örneği
- spark/jobs/aqe_dynamic_join_lab.py: Dinamik AQE örneği
- spark/jobs/aqe_skew_join_lab.py: Skew join örneği
- spark/jobs/data_skew_lab.py: Data skew örneği

## Notlar

- Spark master container'ı için sağlık kontrolü güncellenmiş ve servisler正常 şekilde başlatılacak yapıdadır.
- PostgreSQL başlangıç scriptleri postgres/init altında yer alır.

## Katkı

İsterseniz bu README'yi hem Türkçe hem İngilizce iki dilde genişletebiliriz.
