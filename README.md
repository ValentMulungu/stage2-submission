# 🏦 Nedbank Data Engineering Challenge – Stage 2 Submission

## 👤 Author  
Valent Mulungu

---

# 📌 Overview

This submission implements a full batch data pipeline for Stage 2 of the Nedbank Data Engineering Challenge. The goal was to ingest, clean, validate, and transform raw datasets into analytics-ready outputs while strictly adhering to runtime and data quality constraints.

The pipeline processes:
- Accounts
- Transactions
- Customers

It follows a Bronze → Silver → Gold architecture with strong focus on data quality and runtime stability.

---

# 🏗️ Architecture

## 🔹 Bronze Layer
- Raw ingestion
- Adds metadata
- No transformations

## 🔹 Silver Layer
- Data cleaning
- Deduplication
- Validation
- Quarantine handling

## 🔹 Gold Layer
- fact_transactions
- dim_accounts
- dim_customers
- merchant_subcategory added

---

# ⚙️ Data Quality Rules

Implemented 6 DQ rules:

1. DUPLICATE_DEDUPED – deduplicate transactions
2. ORPHANED_ACCOUNT – quarantine invalid foreign keys
3. TYPE_MISMATCH – cast numeric fields safely
4. DATE_FORMAT – normalize all date formats
5. CURRENCY_VARIANT – standardize to ZAR
6. NULL_REQUIRED – remove invalid primary keys

All issues are tracked in dq_report.json.

---

# 📊 Data Quality Report

Generated at:

/data/output/dq_report.json

Includes:
- Source counts
- DQ issues
- Gold layer counts
- Execution duration

---

# 🚀 Runtime Constraints

| Constraint | Status |
|------|--------|
| 2GB Memory | ✅ |
| 2 CPU | ✅ |
| No Network | ✅ |
| Read-only FS | ✅ |
| /tmp 512MB | ✅ |
| < 30 min runtime | ✅ |

---

# 🔧 Optimisations

- Reduced partitions
- Disabled Snappy compression
- Used uncompressed Parquet
- Controlled file sizes
- Moved Spark temp to /data/output/_spark_tmp

---

# 🐳 How to Run

## Build

docker build --no-cache -t nedbank-stage2 .

## Run

docker run --rm \
  --network=none \
  --memory=2g --memory-swap=2g \
  --cpus=2 \
  --read-only \
  --tmpfs /tmp:rw,size=512m \
  -v "${PWD}/data:/data" \
  nedbank-stage2

---

# 📁 Output

/data/output/
- bronze/
- silver/
- gold/
- dq_report.json

---

# 🧠 Design Decisions

- Used Parquet instead of Delta for runtime stability
- Config-driven DQ rules
- No silent data loss
- Clear separation of layers

---

# 📈 Results

- Full pipeline executed successfully
- Data quality issues handled correctly
- Gold layer is analytics-ready

---

# ✅ Conclusion

The solution is:
- Fully compliant
- Stable under constraints
- Production-style pipeline

