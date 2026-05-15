# 🏦 Banking ETL Pipeline — Bronze → Silver → Gold

A production-grade banking data pipeline built locally with Python and Pandas, replicating the **Medallion Architecture** used by enterprise data engineering teams at banks like TD, RBC, and Scotiabank on Azure.

> **Why I built this:** During my Master's degree I studied Medallion Architecture theoretically. After graduation I decided to implement it end-to-end to bridge the gap between theory and practice — applying the same design patterns a real banking data engineering team uses on Azure Databricks, but runnable on any laptop with zero cloud infrastructure.

---

## 📐 Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                    MEDALLION ARCHITECTURE                           │
│                                                                     │
│  ┌─────────────┐    ┌──────────────┐    ┌──────────────────────┐  │
│  │   BRONZE    │    │   DQ GATE    │    │       SILVER         │  │
│  │─────────────│───▶│──────────────│───▶│──────────────────────│  │
│  │ Raw CSV     │    │ 6 checks     │    │ Cleansed, validated  │  │
│  │ 1,000+ rows │    │ Configurable │    │ Enriched, deduplicated│ │
│  │ Messy data  │    │ thresholds   │    │ Anomaly-flagged      │  │
│  └─────────────┘    └──────────────┘    └──────────┬───────────┘  │
│                                                     │              │
│                      ┌──────────────────────────────▼───────────┐  │
│                      │               GOLD                       │  │
│                      │  Account-level aggregates · BI-ready     │  │
│                      │  risk scores · merchant breakdowns       │  │
│                      └──────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

| Layer | Contents | Equivalent in Production |
|---|---|---|
| **Bronze** | Raw CSV, no transformations, injected DQ issues | Azure Data Lake Gen 2 / Delta raw table |
| **Silver** | Cleansed, validated, enriched transactions | Delta Silver table on Databricks |
| **Gold** | Account-level aggregated summaries | Delta Gold table consumed by Power BI |

---

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- pip

### Installation

```bash
# Clone the repository
git clone https://github.com/SwetaPatel04/banking-etl-pipeline.git
cd banking-etl-pipeline

# Install dependencies
pip install pandas numpy
```

### Run the pipeline

```bash
python3 etl_pipeline.py
```

### View the dashboard

Open `dashboard.html` in any browser — no server needed.

```bash
# macOS
open dashboard.html

# Windows
start dashboard.html

# Linux
xdg-open dashboard.html
```

---

## 📁 Project Structure

```
banking-etl-pipeline/
│
├── etl_pipeline.py           ← Full ETL script — run this
├── dashboard.html            ← Visual dashboard — open in browser
│
├── bronze_transactions.csv   ← Raw generated data (Bronze layer, ~1,005 rows)
├── silver_banking.db         ← SQLite data warehouse (Silver + Gold tables)
├── pipeline_report.json      ← Full DQ report + pipeline metadata
├── watermark.json            ← Control table — tracks incremental load state
│
├── .gitignore
└── README.md
```

---

## 🔄 What the Pipeline Does — Step by Step

### Step 1 — EXTRACT (Bronze Layer)
Generates 1,000 synthetic banking transactions with realistic data using an **exponential distribution** for amounts (most transactions are small; a few are large — mirroring real banking spend patterns). Intentionally injects data quality problems:

| Injected Issue | Count | Why |
|---|---|---|
| Null `account_id` | 20–45 | Simulates missing data from upstream systems |
| Negative `amount` | 8–22 | Simulates erroneous entries from source systems |
| Duplicate `transaction_id` | 3–10 | Simulates double-processing from retries |

Transactions include: 8 merchant categories, 5 channels, 3 currencies (CAD/USD/GBP), 10 first/last name combinations.

---

### Step 2 — DATA QUALITY GATE

Six checks with configurable thresholds and severity levels, mirroring a real **ADF pipeline gate**:

| Check | Threshold | Severity |
|---|---|---|
| Null `account_id` | ≤ 50 | WARNING |
| Negative amounts | ≤ 20 | WARNING |
| Duplicate `transaction_id` | ≤ 10 | WARNING |
| Failed transactions | ≤ 100 | INFO |
| Null `amount` | ≤ 5 | WARNING |
| Null `txn_date` | ≤ 5 | WARNING |

Results: **PASS** / **WARNING** / **INFO** — logged to `pipeline_report.json` and displayed on the dashboard.

---

### Step 3 — TRANSFORM (Bronze → Silver)

Cleansing and enrichment rules applied in order:

1. **Drop null `account_id`** — unprocessable without a primary key
2. **Drop negative / zero amounts** — invalid per business rules
3. **Deduplicate on `transaction_id`** — keep first occurrence
4. **Standardise names** — strip whitespace, title-case, create `full_name` in UPPERCASE (KYC-ready)
5. **Amount bucketing** — `LOW` / `MEDIUM` / `HIGH` / `VERY_HIGH` via `pd.cut()`
6. **Suspicious flag** — `is_suspicious = 1` if `amount > mean × 3.0` (AML proxy)
7. **Watermark filter** — only records newer than `last_max_txn_date` are considered new
8. **Load timestamp** — every Silver record gets a `load_timestamp` for data lineage

---

### Step 4 — LOAD (Silver + Gold)

Written to SQLite (`silver_banking.db`) — two tables:

**`silver_transactions`** — every cleansed transaction record

| Column | Description |
|---|---|
| `transaction_id` | Unique transaction identifier |
| `account_id` | Account holder reference |
| `full_name` | Standardised, uppercased customer name |
| `amount` | Transaction amount (positive only) |
| `amount_category` | LOW / MEDIUM / HIGH / VERY_HIGH |
| `merchant` | Merchant category |
| `channel` | Transaction channel (MOBILE / WEB / ATM etc.) |
| `currency` | CAD / USD / GBP |
| `status` | COMPLETED / PENDING / FAILED |
| `is_suspicious` | 1 if amount > 3× mean, else 0 |
| `load_timestamp` | Pipeline run timestamp |
| `pipeline_run` | Run number |

**`gold_account_summary`** — one row per account, BI-ready

| Column | Description |
|---|---|
| `account_id` | Account identifier |
| `txn_count` | Total transactions |
| `total_amount` | Sum of all amounts |
| `avg_amount` | Average transaction amount |
| `max_amount` | Largest single transaction |
| `suspicious_count` | Count of suspicious transactions |
| `distinct_merchants` | Number of different merchants used |
| `risk_score` | `(suspicious_count / txn_count) × 100` — AML proxy |

---

### Step 5 — WATERMARK (Incremental Load)

State is persisted in `watermark.json`:

```json
{
  "last_run_ts": "2026-05-14 18:44:13",
  "last_max_txn_date": "2026-05-14",
  "run_count": 21
}
```

On every run the pipeline:
1. Reads the last `last_max_txn_date`
2. Filters incoming data to only records **newer** than that date
3. Processes and loads new records
4. Updates the watermark to the new maximum `txn_date`

Run the script a second time — it processes zero duplicate records. This simulates how production pipelines avoid reprocessing billions of historical rows every night.

---

## 📊 Dashboard

Open `dashboard.html` in any browser to see:

| Section | Description |
|---|---|
| Pipeline Architecture bar | Bronze → DQ Gate → Transform → Silver → Gold with record counts |
| Watermark control panel | Run number, last run timestamp, incremental load state |
| KPI summary cards | Total ingested, Silver loaded, records removed, suspicious flagged, Gold rows |
| DQ Gate results table | All 6 checks with PASS / WARNING / INFO badges |
| Transaction status doughnut | COMPLETED / PENDING / FAILED distribution |
| Merchant transaction count | Bar chart by merchant category |
| Merchant total spend | Horizontal bar chart sorted by total spend |
| Gold account table | Top 10 accounts by spend with risk score bars |
| Suspicious transactions | All flagged records with merchant colour-coding |

The dashboard is fully regenerated on every pipeline run — data is embedded directly in the HTML, no server required.

---

## 🔢 Sample Pipeline Output

```
[WATERMARK] Last run: 2026-05-14 18:44:13  |  Run #22

[EXTRACT] Generating synthetic banking transaction data...
  ✓ Bronze CSV written: bronze_transactions.csv  (1,008 rows including 8 duplicates)

[DQ CHECKS] Running data quality validation...
  ✓ null_account_id              :    25  (threshold ≤ 50)  [PASS]
  ✓ negative_amounts             :    14  (threshold ≤ 20)  [PASS]
  ✓ duplicate_txn_ids            :     8  (threshold ≤ 10)  [PASS]
  ℹ failed_transactions          :   202  (threshold ≤ 100) [INFO]

[TRANSFORM] Applying cleansing and transformation rules...
  → Dropped 25 records with null account_id
  → Dropped 14 records with non-positive amounts
  → Removed  8 duplicate transaction_id records
  → Watermark filter: 962 new records since 2026-05-13
  ✓ Silver dataset ready: 962 records  |  35 suspicious flagged

[LOAD] Writing to SQLite warehouse: silver_banking.db
  ✓ silver_transactions: 962 rows loaded
  ✓ gold_account_summary: 50 account rows loaded

[WATERMARK] Updated → last_max_txn_date: 2026-05-14

════════════════════════════════════════════════════════════
  PIPELINE COMPLETE
════════════════════════════════════════════════════════════
  Raw records ingested :   1008
  Records after cleanse:    962  (95.44%)
  Records removed      :     46
  Suspicious flagged   :     35
  Gold account rows    :     50
════════════════════════════════════════════════════════════
```

---

## 🏭 Production Equivalent

Every design decision maps directly to the cloud-native production stack:

| This Project (Local) | Production (Azure) |
|---|---|
| `etl_pipeline.py` (Python/Pandas) | PySpark notebook on Azure Databricks |
| `bronze_transactions.csv` | Azure Data Lake Storage Gen 2 |
| `silver_banking.db` (SQLite) | Delta Lake tables (Silver + Gold) |
| Running manually | Azure Data Factory scheduled trigger |
| `watermark.json` | Delta control table / ADF pipeline state |
| DQ threshold checks | Great Expectations / dbt tests |
| `dashboard.html` | Power BI report connected to Gold layer |
| `pipeline_report.json` | Azure Monitor pipeline audit log |

The PySpark equivalent of every Pandas operation used here:

```python
# This project (Pandas)              # Production (PySpark)
df[df["account_id"].notna()]    →    df.filter(col("account_id").isNotNull())
df.drop_duplicates(["txn_id"])  →    df.dropDuplicates(["transaction_id"])
df.groupby("account_id").agg()  →    df.groupBy("account_id").agg()
pd.cut(df["amount"], bins=[...]) →   when(...).otherwise(...)
df.to_sql("silver", conn)       →    df.write.format("delta").mode("append").save(path)
```

---

## 🛠️ Tech Stack

| Tool | Purpose |
|---|---|
| **Python 3** | Core programming language |
| **Pandas** | DataFrame operations — filter, transform, aggregate |
| **NumPy** | Exponential distribution for realistic amount generation |
| **SQLite** | Local data warehouse (Silver + Gold tables) |
| **Chart.js** | Dashboard charts (loaded via CDN, no install needed) |
| **HTML / CSS** | Dashboard UI — dark-themed, opens in any browser |
| **JSON** | Watermark persistence and pipeline reporting |

---

## 📈 Key Metrics (Latest Run)

| Metric | Value |
|---|---|
| Raw records ingested | 1,008 |
| Records loaded to Silver | 962 |
| Cleansing pass rate | 95.44% |
| Records removed by DQ gate | 46 |
| Suspicious transactions flagged | 35 |
| Gold account summaries | 50 |
| Pipeline runs completed | 21 |

---

## 🔮 Future Enhancements

- [ ] Port to PySpark — replace Pandas with PySpark for distributed processing
- [ ] Deploy to Azure Databricks with Delta tables
- [ ] Add Azure Data Factory pipeline for scheduled orchestration
- [ ] Implement SCD Type 2 for customer dimension history tracking
- [ ] Add PII masking for account numbers and customer names
- [ ] Integrate Great Expectations for production-grade DQ framework
- [ ] Add pytest unit tests for each transformation function
- [ ] Add structured logging (replace print statements with Python `logging` module)
- [ ] Implement MERGE (upsert) for idempotent Silver loads
- [ ] Connect Gold layer to Power BI for live reporting

---

## 🧠 Concepts Demonstrated

| Concept | Implementation |
|---|---|
| Medallion Architecture | Bronze → Silver → Gold layers with clear separation |
| Incremental Load | Watermark-based filtering using `watermark.json` |
| Data Quality Gate | 6 configurable checks with PASS / WARNING / INFO severity |
| Anomaly Detection | Rule-based suspicious flag (3× mean threshold) — AML proxy |
| Data Lineage | `load_timestamp` and `pipeline_run` columns on every record |
| Idempotent Design | Records removed before re-insert to prevent duplicates |
| Control Table Pattern | `watermark.json` tracks pipeline state across runs |
| Risk Scoring | `risk_score = (suspicious_count / txn_count) × 100` per account |
| ETL Audit Trail | `pipeline_report.json` captures full run metadata |
| Schema Enforcement | Typed columns and explicit DQ rules prevent bad data from loading |

---

## 👩‍💻 About

Built by **Sweta Patel** — Data Engineer | MCS Graduate, Algoma University

This project was built after graduation to translate theoretical knowledge of Medallion Architecture into a working, end-to-end implementation. The design mirrors what a banking data engineering team at TD, RBC, or Scotiabank would build on Azure — using locally available tools so the architecture and patterns are demonstrable without cloud infrastructure.

- LinkedIn: [linkedin.com/in/sweta-patel](https://linkedin.com/in/sweta-patel)
- GitHub: [github.com/SwetaPatel04](https://github.com/SwetaPatel04)
- Email: sweta43etava@gmail.com
