# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "73199b41-ef72-4908-9edf-c04481264e0a",
# META       "default_lakehouse_name": "sales_lakehouse",
# META       "default_lakehouse_workspace_id": "6a3241b1-5466-4fed-aff0-f684953e5c03",
# META       "known_lakehouses": [
# META         {
# META           "id": "73199b41-ef72-4908-9edf-c04481264e0a"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # transform_sales — Lakehouse demo notebook
# **Global Fabric Data Days 2026 · Data Analytics Group · Lakehouses session (Demo 4)**
# 
# This notebook takes raw sales data from **Bronze → Silver → Gold** using PySpark and Delta Lake.
# 
# **Before you run:**
# 1. Import this notebook into your Fabric workspace (*Workspace → Import → Notebook*).
# 2. Attach it to your lakehouse (`sales_lakehouse`) via **Add data items → Existing lakehouse** in the Explorer pane.
# 3. Make sure `sales_2026.csv` is uploaded to `Files/raw/` (done in Demo 1, or by the pipeline's Copy activity in Demo 3).
# 
# The attached (default) lakehouse is what makes relative paths like `Files/raw/...` and `saveAsTable(...)` work.

# MARKDOWN ********************

# ## 1 · READ — Load the bronze data
# Read the raw CSV exactly as it landed. `inferSchema` is fine for a demo; production code should declare an explicit schema.

# CELL ********************

from pyspark.sql.functions import col, to_date, round as sround, sum as ssum, countDistinct, date_format

# Read raw CSV from the lakehouse Files area (bronze / landing zone)
df_bronze = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("Files/raw/sales_2026.csv")
)

print(f"Rows loaded: {df_bronze.count()}")
df_bronze.printSchema()
display(df_bronze.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Quantify the mess before we clean it
total = df_bronze.count()
dupes = total - df_bronze.dropDuplicates().count()
null_qty = df_bronze.filter(col("qty").isNull()).count()
print(f"Total rows:      {total}")
print(f"Exact duplicates:{dupes:>5}")
print(f"Missing qty:     {null_qty:>5}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2 · CLEAN — Build the silver table
# Deduplicate, drop rows that can't be salvaged, enforce types, and derive a `revenue` column.

# CELL ********************

df_silver = (
    df_bronze
    .dropDuplicates()                                   # remove exact duplicate rows
    .filter(col("qty").isNotNull())                     # drop rows with missing quantity
    .withColumn("order_date", to_date(col("order_date")))
    .withColumn("qty",        col("qty").cast("int"))
    .withColumn("unit_price", col("unit_price").cast("double"))
    .withColumn("revenue",    sround(col("qty") * col("unit_price"), 2))
)

print(f"Silver rows: {df_silver.count()}")
display(df_silver.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3 · WRITE — Save silver as a managed Delta table
# `saveAsTable` writes Delta Parquet into the lakehouse `Tables/` area — with V-Order applied for fast Power BI reads. It's instantly visible to the SQL analytics endpoint and the default semantic model.

# CELL ********************

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("sales_silver")
)
print("✅ sales_silver written — check the Tables node in the Lakehouse Explorer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4 · SQL — Query the table in-notebook
# The `%%sql` cell magic runs Spark SQL against the same tables — great for validating with the language your analysts speak.

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT
# MAGIC     region,
# MAGIC     COUNT(DISTINCT order_id)      AS orders,
# MAGIC     ROUND(SUM(revenue), 2)        AS total_revenue,
# MAGIC     ROUND(AVG(revenue), 2)        AS avg_order_value
# MAGIC FROM sales_silver
# MAGIC GROUP BY region
# MAGIC ORDER BY total_revenue DESC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5 · AGGREGATE — Build the gold table
# Business-ready aggregate: revenue by region and month, ready for a Direct Lake report or the SQL endpoint.

# CELL ********************

df_gold = (
    df_silver
    .withColumn("order_month", date_format(col("order_date"), "yyyy-MM"))
    .groupBy("region", "order_month")
    .agg(
        countDistinct("order_id").alias("orders"),
        ssum("qty").alias("units_sold"),
        sround(ssum("revenue"), 2).alias("total_revenue"),
    )
    .orderBy("order_month", "region")
)

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("revenue_by_region_gold")
)

display(df_gold)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Every write is a version in the transaction log
# MAGIC DESCRIBE HISTORY sales_silver

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Time travel: query the table as it was at version 0
# MAGIC SELECT COUNT(*) AS rows_at_v0
# MAGIC FROM sales_silver VERSION AS OF 0

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Compact small files for better read performance
# MAGIC OPTIMIZE sales_silver

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Wrap-up
# | Table | Layer | Built by |
# |---|---|---|
# | `Files/raw/sales_2026.csv` | Bronze (files) | Upload / Copy activity |
# | `sales_raw` | Bronze (table) | Load to Tables (Demo 1) |
# | `products` | Bronze (table) | Dataflow Gen2 (Demo 2) |
# | `sales_silver` | Silver | **This notebook** |
# | `revenue_by_region_gold` | Gold | **This notebook** |
# 
# Add this notebook as a **Notebook activity** in `daily_sales_pipeline` (Demo 3) and the whole flow runs on a schedule.
# 
# **Keep learning:** MS Learn → *Get started with lakehouses in Microsoft Fabric* · *Use Apache Spark in Microsoft Fabric*
