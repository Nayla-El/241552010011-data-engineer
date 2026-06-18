# Arsitektur Pipeline Fraud Detection Real-Time

## Overview

Pipeline ini menghubungkan sumber transaksi e-commerce ke sistem deteksi fraud real-time menggunakan:

- Apache Kafka sebagai ingestion layer
- Apache Spark Structured Streaming sebagai processing & scoring
- Apache HBase sebagai low-latency store
- HDFS/Data Lake sebagai archive untuk analitik offline

## Data Flow

1. Kafka producer mem-publish transaksi ke topic `transactions`.
2. Spark Structured Streaming membaca dari topic tersebut, melakukan:
   - Data cleaning (missing values, format timestamp)
   - Windowed aggregation per user
   - Feature engineering dan scoring risiko
3. Hasil scoring:
   - Ditulis ke Kafka topic `fraud_scores` untuk konsumsi aplikasi lain.
   - Disimpan ke HBase table `fraud:transactions` untuk query historis.
4. Data mentah dan hasil scoring diarsipkan di HDFS/Data Lake (Parquet).

## Deployment

- Spark berjalan di atas YARN.
- Kafka dan HBase dikelola sebagai cluster terpisah tetapi berada di jaringan yang sama.
- Konfigurasi utama disimpan di folder `configs/`.