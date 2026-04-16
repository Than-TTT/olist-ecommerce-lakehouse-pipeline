# 🏗️ Data Lakehouse — Olist E-Commerce

> Hệ thống phân tích dữ liệu thương mại điện tử xây dựng trên kiến trúc **Medallion** với 3 lớp xử lý, tích hợp PySpark, HDFS và Trino.

![Architecture](https://img.shields.io/badge/Architecture-Medallion-7F77DD?style=flat-square)
![PySpark](https://img.shields.io/badge/Engine-PySpark-378ADD?style=flat-square)
![Storage](https://img.shields.io/badge/Storage-HDFS-1D9E75?style=flat-square)
![Query](https://img.shields.io/badge/Query-Trino-D85A30?style=flat-square)
![Metastore](https://img.shields.io/badge/Metastore-Hive-BA7517?style=flat-square)

---

## 📋 Mục lục

- [Tổng quan](#-tổng-quan)
- [Kiến trúc hệ thống](#-kiến-trúc-hệ-thống)
- [Khởi động môi trường](#-khởi-động-môi-trường)
- [Luồng xử lý dữ liệu](#-luồng-xử-lý-dữ-liệu)
- [Mô tả các script](#-mô-tả-các-script)
- [Dataset](#-dataset)
- [Nhóm thực hiện](#-nhóm-thực-hiện)

---

## 🗂️ Tổng quan

Dự án xây dựng hệ thống **Data Lakehouse** phục vụ phân tích dữ liệu thương mại điện tử dựa trên bộ dataset [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

Hệ thống được thiết kế theo kiến trúc **Medallion Architecture** gồm 3 lớp:

| Lớp           | Mô tả                                                          |
| ------------- | -------------------------------------------------------------- |
| 🟠 **Bronze** | Dữ liệu thô (raw data) — ingested trực tiếp từ CSV             |
| 🔵 **Silver** | Dữ liệu đã làm sạch (cleaned & normalized)                     |
| 🟢 **Gold**   | Dữ liệu mô hình hóa — Fact/Dim Tables + Aggregation phục vụ BI |

**Tính năng hệ thống:**

- ETL dữ liệu bằng PySpark
- Lưu trữ phân tán trên HDFS
- Xây dựng Data Mart phục vụ BI
- Trực quan hóa dữ liệu

---

## 🏛️ Kiến trúc hệ thống

```
┌─────────────────────────────────────────┐
│           Dataset (CSV files)           │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│   put_file.py — Upload lên HDFS         │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│  🟠 BRONZE LAYER  (bronze_ingest.py)    │
│     Raw data — không xử lý             │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│  🔵 SILVER LAYER  (cleanBigdata.py)     │
│     Cleaned, normalized data            │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│  🟢 GOLD LAYER    (silver_to_gold.py)   │
│     Fact / Dimension Tables             │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│  📊 AGGREGATION  (create_Aggregation.py)│
│     Data Mart — KPIs & Metrics          │
└──────────────────┬──────────────────────┘
                   │
                   ▼
         BI / Visualization
```

---

## 🚀 Khởi động môi trường

Chạy lần lượt các lệnh sau để khởi động toàn bộ hệ thống:

```bash
# 1. MySQL
sudo service mysql start

# 2. Hadoop
/opt/hadoop/sbin/start-all.sh

# 3. Spark
/opt/spark/sbin/start-all.sh

# 4. Hive Metastore
hive --service metastore

# 5. Trino
sudo /opt/trino/bin/launcher start
```

---

## 🔄 Luồng xử lý dữ liệu

```
Dataset (CSV)
    │
    ├─▶ put_file.py           → Đẩy dữ liệu lên HDFS
    │
    ├─▶ bronze_ingest.py      → Ingest vào Bronze Layer
    │
    ├─▶ cleanBigdata.py       → Bronze → Silver (làm sạch)
    │
    ├─▶ silver_to_gold.py     → Silver → Gold (mô hình hóa)
    │
    └─▶ create_Aggregation.py → Gold → Data Mart (tổng hợp KPI)
```

---

## 📜 Mô tả các script

### `put_file.py`

- Upload dữ liệu từ local lên HDFS
- Chuẩn bị dữ liệu đầu vào cho Bronze Layer

---

### `bronze_ingest.py` — 🟠 Bronze Layer

- Đọc dữ liệu CSV từ HDFS
- Ingest dữ liệu vào Bronze Layer ở dạng raw (không xử lý nhiều)
- Ghi log file đã xử lý để tránh duplicate ingestion

---

### `cleanBigdata.py` — 🔵 Silver Layer

Xử lý dữ liệu từ **Bronze → Silver**, bao gồm:

- Xử lý `NULL` values
- Loại bỏ duplicate records
- Chuẩn hóa kiểu dữ liệu
- Làm sạch dữ liệu phục vụ phân tích

---

### `silver_to_gold.py` — 🟢 Gold Layer

Xây dựng mô hình dữ liệu từ **Silver → Gold**, bao gồm:

- **Dimension Tables:** `dim_customer`, `dim_product`, `dim_seller`, `dim_date`
- **Fact Table:** `fact_sales`
- Áp dụng **SCD Type 2** cho dimension tables
- Tích hợp logic thời gian (temporal join)

---

### `create_Aggregation.py` — 📊 Data Mart

Đọc từ `gold.fact_sales`, `gold.dim_product`, `gold.dim_customer`, `gold.dim_date` rồi tạo 8 bảng mart lưu vào schema `gold`:

**Page 1 — Sales Overview**

| Bảng                | Mô tả                                  |
| ------------------- | -------------------------------------- |
| `mart_kpi_sales`    | GMV, tổng số đơn, AOV                  |
| `mart_kpi_customer` | Số lượng new vs returning customers    |
| `mart_sales_trend`  | Doanh thu & số đơn theo tháng/năm      |
| `mart_top_category` | Top 5 danh mục sản phẩm theo doanh thu |

**Page 2 — Operations**

| Bảng                     | Mô tả                                                         |
| ------------------------ | ------------------------------------------------------------- |
| `mart_logistics_kpi`     | Thời gian giao hàng TB, tỉ lệ giao trễ, phí vận chuyển TB     |
| `mart_review_dist`       | Phân phối điểm review (1–5 sao)                               |
| `mart_delay_review`      | Tương quan tốc độ giao hàng (fast/medium/slow) vs điểm review |
| `mart_shipping_analysis` | Giá trung bình & phí ship theo từng sản phẩm/danh mục         |

> Ngoài ra tính và in ra **Pearson correlation** giữa `delivery_days` và `review_score`.

---

## 📦 Dataset

Dữ liệu thuộc bộ **[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)**, gồm các bảng:

```
olist_customers_dataset.csv
olist_orders_dataset.csv
olist_order_items_dataset.csv
olist_order_payments_dataset.csv
olist_products_dataset.csv
olist_order_reviews_dataset.csv
olist_sellers_dataset.csv
```

**Các batch thời gian:**

```
2017_03_24_2056/
2017_04_20_0947/
...
```

---

## 👥 Nhóm thực hiện

**Nhóm 14 — Data Lakehouse Project**
