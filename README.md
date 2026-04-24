# Enterprise Data Quality Patterns on Databricks

This repository demonstrates a production-grade data quality and routing pipeline built natively on the **Databricks Data Intelligence Platform**. 

The objective of this project is to showcase a deep, hands-on understanding of modern Databricks architecture—specifically **Serverless Compute**, **Unity Catalog**, and **Delta Lake**—while integrating cutting-edge open-source validation frameworks (Great Expectations 1.0).

## Architectural Overview

The pipeline implements a highly scalable "Dead Letter Queue" (Quarantine) pattern using the Medallion Architecture principles to prevent silent data corruption.

1. **Distributed Data Simulation:** Utilizes PySpark to generate 1,000,000+ rows of synthetic transaction data, intentionally injecting schema anomalies and data drift.
2. **In-Memory Validation:** Evaluates data quality rules dynamically using Great Expectations 1.0 `ValidationDefinitions`.
3. **Delta Lake Routing (Medallion Pattern):**
   - **Silver Layer (Trusted):** Valid records are written to a Unity Catalog Managed Delta Table.
   - **Bronze Layer (Quarantine):** Invalid records are isolated via anti-joins and written to a separate tracking table for data steward review.
4. **Automated Data Docs:** Compiles validation results into HTML reports rendered natively within the Databricks Workspace UI.

---

## Engineering & Platform Decisions

Building for the *modern* Databricks ecosystem requires moving beyond legacy concepts. This project highlights several architectural adaptations made to align with Databricks' current best practices:

* **Adapting to Spark Connect (Serverless):** Databricks Serverless compute relies on the Spark Connect client, which restricts RDD-level caching (`.persist()`). The Great Expectations execution engine was custom-configured (`persist=False`) to bypass these limitations, ensuring seamless Serverless compatibility.
* **Governance via Unity Catalog:** Legacy DBFS file paths (e.g., `/tmp/`) and public roots are increasingly disabled in secure enterprise environments. This pipeline strictly utilizes **Unity Catalog Managed Tables** (`saveAsTable`), treating data governance and access control as first-class citizens.
* **Modern API Adoption (GX 1.0 Core):** Discarded legacy `Validator` workflows in favor of the newly released GX 1.0 API, utilizing `BatchDefinitions` to cleanly map Spark DataFrames to Expectation Suites.
* **Idempotent Notebook Execution:** Engineered custom Python classes to manage Databricks' interactive memory state. Suites and Checkpoints are dynamically handled to prevent context collisions, ensuring the code is production-ready and fully idempotent across notebook re-runs.

---

## Repository Structure

The project is structured to separate configuration, logic, and orchestration:

```text
├── config.py             # Unity Catalog table mappings and pipeline parameters
├── validator.py          # Modular, object-oriented wrapper for the GX 1.0 validation engine
├── main_pipeline.py      # Databricks notebook orchestrating generation, routing, and reporting
└── README.md
