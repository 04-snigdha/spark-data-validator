# Databricks notebook source
# MAGIC %pip install great_expectations --upgrade

# COMMAND ----------

import config
import validator
import importlib
from pyspark.sql import functions as F

importlib.reload(validator)
importlib.reload(config)


from validator import SparkValidator

cfg = config.get_config()

# 1. Generate/Load Data
df_raw = spark.range(0, cfg['row_count']) \
    .withColumn("transaction_id", F.expr("uuid()")) \
    .withColumn("amount", (F.rand() * 12000)) \
    .withColumn("status", F.expr("stack(3, 'PAID', 'PENDING', 'FAILED')")) \
    .withColumn("timestamp", F.current_timestamp())

# Inject bad data (Nulls)
df_raw = df_raw.withColumn("transaction_id", F.when(F.col("id") % 100 == 0, None).otherwise(F.col("transaction_id")))

# 2. Run Validation
validator_instance = SparkValidator(df_raw)
results = validator_instance.run_validation()

# 3. QUARANTINE LOGIC (The "Pro" Trick)
if not results["success"]:
    print("⚠️ Validation issues detected. Filtering data...")
    
    # Identify valid vs invalid
    df_clean = df_raw.filter(F.col("transaction_id").isNotNull() & (F.col("amount") <= 10000))
    df_quarantine = df_raw.join(df_clean, ["id"], "left_anti")
    
    # Save Clean Data to Silver using Unity Catalog
    df_clean.write.format("delta").mode("overwrite").saveAsTable(cfg['silver_table'])
    
    # Save Bad Data to Quarantine Table using Unity Catalog
    df_quarantine.write.format("delta").mode("append").saveAsTable(cfg['bronze_table'])
    
    print(f"✅ {df_clean.count()} rows moved to Silver ({cfg['silver_table']}).")
    print(f"🛑 {df_quarantine.count()} rows moved to Quarantine ({cfg['bronze_table']}).")
else:
    print("✅ All data passed! Writing to Silver.")
    df_raw.write.format("delta").mode("overwrite").saveAsTable(cfg['silver_table'])

# COMMAND ----------

# 4. Generate & Display HTML Report (The Serverless Workaround)
print("🏗️ Building Great Expectations Data Docs...")

# Tell GX to build the HTML files in the cluster's local temp storage
validator_instance.context.build_data_docs()

# Fetch the URL of the generated index.html
docs_sites = validator_instance.context.get_docs_sites_urls()
local_html_url = docs_sites[0]['site_url']

# Convert the URL (file:///...) to a standard Python file path
local_file_path = local_html_url.replace("file://", "")

# Read the raw HTML file
with open(local_file_path, "r") as file:
    html_content = file.read()

print("📊 Rendering Report...")
# Use Databricks' built-in displayHTML to render it directly in the cell output!
displayHTML(html_content)
