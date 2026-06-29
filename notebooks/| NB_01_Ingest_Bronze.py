# =============================================================================
# Retail Analytics Platform — Microsoft Fabric
# Notebook: NB_01_Ingest_Bronze
# Author: Abobakar Suliman
# Description: End-to-end medallion pipeline Bronze → Silver → Gold
# =============================================================================

# =============================================================================
# CELL 1 — BRONZE LAYER: Generate & Save Raw Data
# =============================================================================

import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta
import random

random.seed(42)
np.random.seed(42)

bronze_path = "/lakehouse/default/Files/bronze/"

# ── CUSTOMERS ────────────────────────────────────────────────────────────────
cities = ["Dubai", "Abu Dhabi", "Sharjah", "London", "New York", "Paris", "Berlin", "Tokyo"]
segments = ["Retail", "Wholesale", "Online"]

customers = pd.DataFrame({
    "customer_id": range(1, 1001),
    "first_name": [f"Customer_{i}" for i in range(1, 1001)],
    "city": np.random.choice(cities, 1000),
    "segment": np.random.choice(segments, 1000),
    "join_date": [
        (datetime(2020, 1, 1) + timedelta(days=random.randint(0, 1400))).strftime("%Y-%m-%d")
        for _ in range(1000)
    ],
    "email": [f"customer_{i}@email.com" for i in range(1, 1001)]
})

# ── PRODUCTS ─────────────────────────────────────────────────────────────────
categories = ["Electronics", "Clothing", "Food & Beverage", "Home & Garden", "Sports"]
brands = ["BrandA", "BrandB", "BrandC", "BrandD", "BrandE"]

products = pd.DataFrame({
    "product_id": range(1, 201),
    "product_name": [f"Product_{i}" for i in range(1, 201)],
    "category": np.random.choice(categories, 200),
    "brand": np.random.choice(brands, 200),
    "unit_cost": np.round(np.random.uniform(5, 500, 200), 2),
    "unit_price": np.round(np.random.uniform(10, 800, 200), 2),
})

# ── STORES ───────────────────────────────────────────────────────────────────
stores = pd.DataFrame({
    "store_id": range(1, 21),
    "store_name": [f"Store_{i}" for i in range(1, 21)],
    "city": np.random.choice(cities, 20),
    "region": np.random.choice(["MENA", "Europe", "Americas", "Asia"], 20),
    "open_date": [
        (datetime(2018, 1, 1) + timedelta(days=random.randint(0, 1000))).strftime("%Y-%m-%d")
        for _ in range(20)
    ]
})

# ── SALES ────────────────────────────────────────────────────────────────────
n_sales = 50000

sales = pd.DataFrame({
    "sale_id": range(1, n_sales + 1),
    "sale_date": [
        (datetime(2022, 1, 1) + timedelta(days=random.randint(0, 730))).strftime("%Y-%m-%d")
        for _ in range(n_sales)
    ],
    "customer_id": np.random.randint(1, 1001, n_sales),
    "product_id": np.random.randint(1, 201, n_sales),
    "store_id": np.random.randint(1, 21, n_sales),
    "quantity": np.random.randint(1, 20, n_sales),
    "discount_pct": np.random.choice([0, 5, 10, 15, 20], n_sales),
})

# ── SAVE TO BRONZE ────────────────────────────────────────────────────────────
customers.to_csv(f"{bronze_path}customers.csv", index=False)
products.to_csv(f"{bronze_path}products.csv", index=False)
stores.to_csv(f"{bronze_path}stores.csv", index=False)
sales.to_csv(f"{bronze_path}sales.csv", index=False)

print("✅ customers.csv  —", len(customers), "rows")
print("✅ products.csv   —", len(products), "rows")
print("✅ stores.csv     —", len(stores), "rows")
print("✅ sales.csv      —", len(sales), "rows")
print("\n🥉 Bronze layer loaded!")


# =============================================================================
# CELL 2 — SILVER LAYER: Clean & Transform
# =============================================================================

from pyspark.sql.functions import col, round, to_date, datediff, current_date

# ── LOAD FROM BRONZE ──────────────────────────────────────────────────────────
customers_df = spark.read.option("header", True).option("inferSchema", True).csv("Files/bronze/customers.csv")
products_df  = spark.read.option("header", True).option("inferSchema", True).csv("Files/bronze/products.csv")
stores_df    = spark.read.option("header", True).option("inferSchema", True).csv("Files/bronze/stores.csv")
sales_df     = spark.read.option("header", True).option("inferSchema", True).csv("Files/bronze/sales.csv")

# ── CLEAN CUSTOMERS ───────────────────────────────────────────────────────────
# Cast join_date, calculate tenure, remove duplicates and nulls
customers_clean = customers_df \
    .withColumn("join_date", to_date(col("join_date"), "yyyy-MM-dd")) \
    .withColumn("customer_tenure_days", datediff(current_date(), col("join_date"))) \
    .dropDuplicates(["customer_id"]) \
    .dropna(subset=["customer_id", "city", "segment"])

# ── CLEAN PRODUCTS ────────────────────────────────────────────────────────────
# Calculate margin %, remove products where cost > price (data quality issue)
products_clean = products_df \
    .withColumn("margin_pct", round((col("unit_price") - col("unit_cost")) / col("unit_price") * 100, 2)) \
    .filter(col("unit_price") > col("unit_cost")) \
    .dropDuplicates(["product_id"])

# ── CLEAN STORES ──────────────────────────────────────────────────────────────
stores_clean = stores_df \
    .withColumn("open_date", to_date(col("open_date"), "yyyy-MM-dd")) \
    .dropDuplicates(["store_id"])

# ── CLEAN SALES ───────────────────────────────────────────────────────────────
# Cast date, calculate discount multiplier, remove invalid records
sales_clean = sales_df \
    .withColumn("sale_date", to_date(col("sale_date"), "yyyy-MM-dd")) \
    .withColumn("discount_multiplier", round(1 - col("discount_pct") / 100, 2)) \
    .filter(col("quantity") > 0) \
    .dropDuplicates(["sale_id"])

# ── SAVE AS MANAGED DELTA TABLES ─────────────────────────────────────────────
# Note: saveAsTable() used instead of .save(path) — Fabric manages Delta
# storage location automatically, avoiding OneLake permission issues
customers_clean.write.format("delta").mode("overwrite").saveAsTable("silver_customers")
products_clean.write.format("delta").mode("overwrite").saveAsTable("silver_products")
stores_clean.write.format("delta").mode("overwrite").saveAsTable("silver_stores")
sales_clean.write.format("delta").mode("overwrite").saveAsTable("silver_sales")

print("✅ silver_customers —", customers_clean.count(), "rows")
print("✅ silver_products  —", products_clean.count(), "rows")
print("✅ silver_stores    —", stores_clean.count(), "rows")
print("✅ silver_sales     —", sales_clean.count(), "rows")
print("\n🥈 Silver layer done!")


# =============================================================================
# CELL 3 — GOLD LAYER: Business Aggregates
# =============================================================================

from pyspark.sql.functions import col, round, sum, count, avg, month, year

# ── LOAD SILVER TABLES ────────────────────────────────────────────────────────
customers = spark.table("silver_customers")
products  = spark.table("silver_products")
stores    = spark.table("silver_stores")
sales     = spark.table("silver_sales")

# ── JOIN ALL DIMENSIONS ───────────────────────────────────────────────────────
# Rename city columns to avoid ambiguity between customers and stores
sales_enriched = sales \
    .join(customers.withColumnRenamed("city", "customer_city"), "customer_id") \
    .join(products, "product_id") \
    .join(stores.withColumnRenamed("city", "store_city"), "store_id") \
    .withColumn("revenue", round(col("quantity") * col("unit_price") * col("discount_multiplier"), 2)) \
    .withColumn("cost",    round(col("quantity") * col("unit_cost"), 2)) \
    .withColumn("profit",  round(col("revenue") - col("cost"), 2)) \
    .withColumn("year",    year(col("sale_date"))) \
    .withColumn("month",   month(col("sale_date")))

# ── GOLD TABLE 1: Revenue by Category & Region ───────────────────────────────
# Business question: Which categories drive the most revenue by region?
gold_revenue_by_category = sales_enriched \
    .groupBy("year", "month", "category", "region") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        round(sum("profit"), 2).alias("total_profit"),
        round(avg("margin_pct"), 2).alias("avg_margin_pct"),
        count("sale_id").alias("total_orders")
    )

# ── GOLD TABLE 2: Customer Segment Performance ────────────────────────────────
# Business question: Which customer segments spend the most?
gold_customer_segments = sales_enriched \
    .groupBy("year", "month", "segment", "customer_city") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        round(sum("profit"), 2).alias("total_profit"),
        count("sale_id").alias("total_orders"),
        round(avg("customer_tenure_days"), 0).alias("avg_tenure_days")
    )

# ── GOLD TABLE 3: Store Performance ──────────────────────────────────────────
# Business question: Which stores perform best by region?
gold_store_performance = sales_enriched \
    .groupBy("year", "month", "store_name", "store_city", "region") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        round(sum("profit"), 2).alias("total_profit"),
        count("sale_id").alias("total_orders"),
        round(avg("discount_pct"), 2).alias("avg_discount_pct")
    )

# ── GOLD TABLE 4: Product Performance ────────────────────────────────────────
# Business question: Which products sell the most units?
gold_product_performance = sales_enriched \
    .groupBy("year", "category", "brand", "product_name") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        round(sum("profit"), 2).alias("total_profit"),
        count("sale_id").alias("total_orders"),
        sum("quantity").alias("total_units_sold")
    )

# ── SAVE GOLD TABLES ──────────────────────────────────────────────────────────
gold_revenue_by_category.write.format("delta").mode("overwrite").saveAsTable("gold_revenue_by_category")
gold_customer_segments.write.format("delta").mode("overwrite").saveAsTable("gold_customer_segments")
gold_store_performance.write.format("delta").mode("overwrite").saveAsTable("gold_store_performance")
gold_product_performance.write.format("delta").mode("overwrite").saveAsTable("gold_product_performance")

print("✅ gold_revenue_by_category  —", gold_revenue_by_category.count(), "rows")
print("✅ gold_customer_segments    —", gold_customer_segments.count(), "rows")
print("✅ gold_store_performance    —", gold_store_performance.count(), "rows")
print("✅ gold_product_performance  —", gold_product_performance.count(), "rows")
print("\n🥇 Gold layer done!")


# =============================================================================
# PRODUCTION NOTES
# =============================================================================
# Current: Full refresh — all layers reprocessed on every run
#
# Production improvements:
# 1. Incremental load on sales using Delta MERGE:
#    - Insert only new sale_ids not already in silver_sales
# 2. SCD Type 2 on dimension tables:
#    - Track historical changes with valid_from / valid_to columns
# 3. Star schema with shared date dimension:
#    - Enable unified DAX measures across all gold tables
# 4. Row-level security on Power BI:
#    - Restrict data access by region or business unit
# =============================================================================
