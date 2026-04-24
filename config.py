# Use widgets to make the notebook interactive
from pyspark.sql import SparkSession

def get_config():
    return {
        "bronze_table": "main.default.validator_bronze_quarantine",
        "silver_table": "main.default.validator_silver_clean",
        "row_count": 1_000_000
    }