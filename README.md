# 🏪 Retail Analytics Platform — Microsoft Fabric

An end-to-end data engineering project built on Microsoft Fabric, 
implementing a medallion lakehouse architecture (Bronze → Silver → Gold) 
with automated orchestration and a Power BI executive dashboard.

## 🏗️ Architecture
## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Platform | Microsoft Fabric |
| Storage | OneLake (Delta format) |
| Transformation | PySpark (Fabric Notebooks) |
| Orchestration | Fabric Data Pipeline (daily 6AM) |
| Semantic Layer | Direct Lake Semantic Model |
| Visualization | Power BI |

## 📦 Data Model

### Bronze Layer — Raw Ingestion
| Table | Rows | Description |
|---|---|---|
| customers.csv | 1,000 | Customer profiles with city and segment |
| products.csv | 200 | Product catalog with cost and price |
| stores.csv | 20 | Store locations across 4 regions |
| sales.csv | 50,000 | Transactional sales records (2022-2024) |

### Silver Layer — Cleaned Delta Tables
| Table | Rows | Transformations Applied |
|---|---|---|
| silver_customers | 1,000 | Date casting, tenure calculation |
| silver_products | 139 | Margin % calculation, invalid records removed |
| silver_stores | 20 | Date casting, deduplication |
| silver_sales | 50,000 | Date casting, discount multiplier, deduplication |

### Gold Layer — Business Aggregates
| Table | Rows | Business Question |
|---|---|---|
| gold_revenue_by_category | 498 | Which categories drive the most revenue? |
| gold_customer_segments | 597 | Which segments spend the most? |
| gold_store_performance | 497 | Which stores perform best by region? |
| gold_product_performance | 313 | Which products sell the most units? |

## 📊 Dashboard KPIs
- **Total Revenue:** 156.01M
- **Total Profit:** 79.64M
- **Profit Margin:** 51.05%
- **Total Orders:** 35K

## ⚙️ Pipeline
- Automated daily refresh at 6:00 AM (UTC+4 Abu Dhabi)
- Email failure notifications configured
- Full refresh pattern (Bronze → Silver → Gold in single run)

## ⚠️ Known Limitations & Production Improvements
- **Full refresh only** — production would use Delta MERGE for incremental loads on fact tables and SCD Type 2 for dimension tables
- **Synthetic data** — real implementation would connect to source systems via Fabric Data Factory
- **No star schema** — a shared date dimension would enable unified DAX measures across all gold tables
- **No row-level security** — production would implement RLS for multi-tenant reporting

## 👤 Author
**Abobakar Suliman** — Data Engineer | Microsoft Certified Fabric Analytics Engineer Associate (DP-700)

📧 abobakarsuliman28@gmail.com
📍 Dubai, UAE
