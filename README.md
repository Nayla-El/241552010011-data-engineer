# Real-Time E-Commerce Fraud Detection Pipeline

## 📌 Deskripsi Proyek

Proyek ini merupakan implementasi sistem **deteksi fraud (kecurangan)** pada transaksi e-commerce secara **real-time** menggunakan teknologi Big Data. Sistem ini dirancang untuk memproses data transaksi yang masuk secara streaming, menganalisisnya, dan mengidentifikasi potensi aktivitas mencurigakan.

Pipeline ini memanfaatkan integrasi beberapa tools seperti **Kafka**, **Apache Spark**, dan **HBase** untuk menghasilkan sistem yang scalable dan efisien.

---

## 🧩 Arsitektur Sistem

Secara umum, alur sistem adalah sebagai berikut:

1. **Producer (Kafka)**
   Mengirim data transaksi secara real-time ke Kafka topic.

2. **Stream Processing (Apache Spark)**
   Memproses data streaming dari Kafka dan melakukan analisis untuk mendeteksi indikasi fraud.

3. **Storage (HBase)**
   Menyimpan hasil transaksi dan data yang telah dianalisis.

---

## 📁 Struktur Folder

```
realtime-ecommerce-fraud-pipeline/
│
├── README.md
├── kafka/
│   └── kafka_producer_transactions.py
├── spark/
│   ├── fraud_streaming_job.py
│   └── requirements.txt
├── hbase/
│   └── hbase_table_definition.txt
├── configs/
│   ├── spark.conf
│   ├── kafka.properties
│   └── hbase-site.xml
└── docs/
    └── architecture.md
```

---

## ⚙️ Teknologi yang Digunakan

* Python
* Apache Kafka
* Apache Spark (Structured Streaming)
* HBase
* Hadoop Ecosystem

---

## 🚀 Cara Menjalankan Proyek

### 1. Menjalankan Kafka Producer

Masuk ke folder kafka dan jalankan:

```
python kafka_producer_transactions.py
```

### 2. Menjalankan Spark Streaming

Masuk ke folder spark dan jalankan:

```
spark-submit fraud_streaming_job.py
```

### 3. Setup HBase

Gunakan file:

```
hbase_table_definition.txt
```

untuk membuat tabel yang diperlukan di HBase.

---

## 🔍 Fitur Utama

* Pemrosesan data transaksi secara real-time
* Deteksi indikasi fraud sederhana (rule-based)
* Integrasi Kafka dan Spark Streaming
* Penyimpanan data hasil analisis ke HBase

---

## 📊 Contoh Kasus Fraud

Beberapa indikator fraud yang dapat dideteksi:

* Transaksi dengan nominal sangat besar
* Transaksi berulang dalam waktu singkat
* Aktivitas dari lokasi yang tidak biasa

---

## 📌 Catatan

Proyek ini merupakan simulasi/pembelajaran untuk memahami implementasi pipeline data streaming dan bukan sistem produksi.

---

## 👤 Author

Dibuat untuk keperluan pembelajaran dan tugas Data Engineering.

---
