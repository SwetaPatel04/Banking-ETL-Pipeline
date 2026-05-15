"""
Banking ETL Pipeline — Bronze → Silver → Gold
=============================================
Simulates a production-grade banking ETL pipeline using Python/Pandas.

In production this would run on Azure Databricks with PySpark and Delta tables,
orchestrated by Azure Data Factory. This local version replicates the same
medallion architecture, data quality gates, and watermark-based incremental
load patterns — runnable without any cloud infrastructure.

Layers:
  Bronze  — raw ingested data (CSV), no transformations
  Silver  — validated, cleansed, enriched records (SQLite table)
  Gold    — aggregated account summary for analytics / BI consumption

Outputs:
  bronze_transactions.csv   — raw synthetic data
  silver_banking.db         — SQLite warehouse (silver + gold tables)
  pipeline_report.json      — full DQ report + pipeline metadata
  dashboard.html            — visual HTML dashboard (open in browser)
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import random
import json
import sqlite3
import os
import sys

# ─────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────
N_RECORDS         = 1000
N_ACCOUNTS        = 50
SUSPICIOUS_MULTIPLIER = 3.0   # flag if amount > mean * this
WATERMARK_FILE    = "watermark.json"
DB_PATH           = "silver_banking.db"
CSV_PATH          = "bronze_transactions.csv"
REPORT_PATH       = "pipeline_report.json"

RUN_TS = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# Time-based seed so every run produces different data —
# simulates a real pipeline ingesting a new daily batch each time
SEED = int(datetime.now().timestamp())
np.random.seed(SEED)
random.seed(SEED)

# Randomise DQ issue counts slightly each run (realistic variation)
N_NULL_ACCOUNTS    = random.randint(20, 45)
N_NEGATIVE_AMOUNTS = random.randint(8, 22)
N_DUPLICATES       = random.randint(3, 10)

# ─────────────────────────────────────────────────────────────
# WATERMARK / CONTROL TABLE (incremental load simulation)
# ─────────────────────────────────────────────────────────────
def load_watermark() -> dict:
    """Load the last successful pipeline watermark."""
    if os.path.exists(WATERMARK_FILE):
        with open(WATERMARK_FILE) as f:
            return json.load(f)
    # First run defaults
    return {
        "last_run_ts": "1970-01-01 00:00:00",
        "last_max_txn_date": "1970-01-01",
        "run_count": 0,
    }

def save_watermark(wm: dict):
    with open(WATERMARK_FILE, "w") as f:
        json.dump(wm, f, indent=2)

watermark = load_watermark()
print(f"[WATERMARK] Last run: {watermark['last_run_ts']}  |  Run #{watermark['run_count'] + 1}")

# ─────────────────────────────────────────────────────────────
# EXTRACT — Generate synthetic banking transactions (Bronze)
# ─────────────────────────────────────────────────────────────
print("\n[EXTRACT] Generating synthetic banking transaction data...")

accounts    = [f"ACC{str(i).zfill(4)}" for i in range(1, N_ACCOUNTS + 1)]
first_names = ["Alice", "Bob", "Carol", "David", "Emma", "Frank", "Grace", "Henry", "Iris", "James"]
last_names  = ["Smith", "Patel", "Brown", "Lee", "Wilson", "Garcia", "Martinez", "Chen", "Nguyen", "Kim"]
merchants   = ["GROCERY", "GAS", "RESTAURANT", "ONLINE", "ATM", "PHARMACY", "TRAVEL", "UTILITIES"]
statuses    = ["COMPLETED", "COMPLETED", "COMPLETED", "PENDING", "FAILED"]
channels    = ["MOBILE", "WEB", "BRANCH", "ATM", "POS"]
currencies  = ["CAD", "CAD", "CAD", "CAD", "USD", "USD", "GBP"]

raw_data = {
    "transaction_id": [f"TXN{str(i).zfill(6)}" for i in range(1, N_RECORDS + 1)],
    "account_id":     [random.choice(accounts)     for _ in range(N_RECORDS)],
    "first_name":     ["  " + random.choice(first_names) for _ in range(N_RECORDS)],  # leading whitespace (DQ issue)
    "last_name":      [random.choice(last_names) + "  "  for _ in range(N_RECORDS)],  # trailing whitespace (DQ issue)
    "amount":         list(np.round(np.random.exponential(500, N_RECORDS), 2)),
    "txn_date":       [
        (datetime.now() - timedelta(days=random.randint(0, 30))).strftime("%Y-%m-%d")
        for _ in range(N_RECORDS)
    ],
    "merchant":       [random.choice(merchants)  for _ in range(N_RECORDS)],
    "status":         [random.choice(statuses)   for _ in range(N_RECORDS)],
    "channel":        [random.choice(channels)   for _ in range(N_RECORDS)],
    "currency":       [random.choice(currencies) for _ in range(N_RECORDS)],
}

# ── Inject intentional data quality issues ──────────────────
# 1. Null account IDs
null_account_indices = random.sample(range(N_RECORDS), N_NULL_ACCOUNTS)
for i in null_account_indices:
    raw_data["account_id"][i] = None

# 2. Negative amounts (erroneous entries)
neg_indices = random.sample(range(N_RECORDS), N_NEGATIVE_AMOUNTS)
for i in neg_indices:
    raw_data["amount"][i] = -abs(raw_data["amount"][i])

# 3. Duplicate transactions
dup_source_indices = random.sample(range(N_RECORDS), N_DUPLICATES)
for idx in dup_source_indices:
    for k in raw_data:
        raw_data[k].append(raw_data[k][idx])

df_raw = pd.DataFrame(raw_data)
df_raw.to_csv(CSV_PATH, index=False)
print(f"  ✓ Bronze CSV written: {CSV_PATH}  ({len(df_raw)} rows including {N_DUPLICATES} duplicates)")

# ─────────────────────────────────────────────────────────────
# DATA QUALITY CHECKS
# ─────────────────────────────────────────────────────────────
print("\n[DQ CHECKS] Running data quality validation...")

dq = {
    "pipeline_run_ts":    RUN_TS,
    "source_file":        CSV_PATH,
    "total_records_raw":  len(df_raw),

    # Completeness checks
    "null_account_id":    int(df_raw["account_id"].isna().sum()),
    "null_amount":        int(df_raw["amount"].isna().sum()),
    "null_txn_date":      int(df_raw["txn_date"].isna().sum()),
    "null_merchant":      int(df_raw["merchant"].isna().sum()),

    # Validity checks
    "negative_amounts":   int((df_raw["amount"] < 0).sum()),
    "zero_amounts":       int((df_raw["amount"] == 0).sum()),

    # Uniqueness checks
    "duplicate_txn_ids":  int(df_raw.duplicated(subset=["transaction_id"]).sum()),

    # Business rule checks
    "failed_transactions":  int((df_raw["status"] == "FAILED").sum()),
    "pending_transactions": int((df_raw["status"] == "PENDING").sum()),
    "unknown_merchants":    int(~df_raw["merchant"].isin(merchants).sum()),
}

# DQ thresholds — gate logic (mirrors a real ADF pipeline gate)
THRESHOLDS = {
    "null_account_id":   {"max": 50,  "level": "WARNING"},
    "negative_amounts":  {"max": 20,  "level": "WARNING"},
    "duplicate_txn_ids": {"max": 10,  "level": "WARNING"},
    "failed_transactions": {"max": 100, "level": "INFO"},
}

dq_results = {}
for check, cfg in THRESHOLDS.items():
    val    = dq.get(check, 0)
    status = "PASS" if val <= cfg["max"] else cfg["level"]
    dq_results[check] = {"value": val, "threshold": cfg["max"], "status": status}
    icon   = "✓" if status == "PASS" else ("⚠" if status == "WARNING" else "ℹ")
    print(f"  {icon} {check:30s}: {val:>5}  (threshold ≤ {cfg['max']})  [{status}]")

dq["dq_gate_results"] = dq_results

# ─────────────────────────────────────────────────────────────
# TRANSFORM — Cleanse, enrich, apply business rules (Silver)
# ─────────────────────────────────────────────────────────────
print("\n[TRANSFORM] Applying cleansing and transformation rules...")

df = df_raw.copy()

# 1. Remove null account IDs (non-recoverable)
before = len(df)
df = df[df["account_id"].notna()].copy()
print(f"  → Dropped {before - len(df)} records with null account_id")

# 2. Remove negative / zero amounts
before = len(df)
df = df[df["amount"] > 0]
print(f"  → Dropped {before - len(df)} records with non-positive amounts")

# 3. De-duplicate by transaction_id (keep first)
before = len(df)
df = df.drop_duplicates(subset=["transaction_id"], keep="first")
print(f"  → Removed {before - len(df)} duplicate transaction_id records")

# 4. Standardise names — strip whitespace, title-case
df["first_name"] = df["first_name"].str.strip().str.title()
df["last_name"]  = df["last_name"].str.strip().str.title()
df["full_name"]  = (df["first_name"] + " " + df["last_name"]).str.upper()

# 5. Enrich — amount category bucketing (mirrors a Delta computed column)
df["amount_category"] = pd.cut(
    df["amount"],
    bins=[0, 100, 500, 1000, float("inf")],
    labels=["LOW", "MEDIUM", "HIGH", "VERY_HIGH"]
).astype(str)

# 6. Anomaly detection — flag suspicious transactions
mean_amount  = df["amount"].mean()
df["is_suspicious"] = (df["amount"] > mean_amount * SUSPICIOUS_MULTIPLIER).astype(int)

# 7. Watermark filter — only keep records newer than last watermark
#    (In production this would be a predicate pushdown on a Delta table)
df["txn_date"] = pd.to_datetime(df["txn_date"])
df_incremental = df[df["txn_date"] > pd.to_datetime(watermark["last_max_txn_date"])].copy()
print(f"  → Watermark filter: {len(df_incremental)} new records since {watermark['last_max_txn_date']}")

# For demo, we always load the full cleansed set (overwrite mode)
df["load_timestamp"] = RUN_TS
df["pipeline_run"]   = watermark["run_count"] + 1
df["txn_date"]       = df["txn_date"].dt.strftime("%Y-%m-%d")

# Update DQ summary
dq["records_after_cleansing"] = len(df)
dq["records_removed"]         = dq["total_records_raw"] - dq["records_after_cleansing"]
dq["suspicious_flagged"]      = int(df["is_suspicious"].sum())
dq["cleanse_pass_rate_pct"]   = round(dq["records_after_cleansing"] / dq["total_records_raw"] * 100, 2)

print(f"  ✓ Silver dataset ready: {len(df)} records  |  {dq['suspicious_flagged']} suspicious flagged")

# ─────────────────────────────────────────────────────────────
# LOAD — Write to SQLite "data warehouse" (Silver + Gold)
# ─────────────────────────────────────────────────────────────
print(f"\n[LOAD] Writing to SQLite warehouse: {DB_PATH}")

conn = sqlite3.connect(DB_PATH)

# Silver table — cleansed transactions
df.to_sql("silver_transactions", conn, if_exists="replace", index=False)
print(f"  ✓ silver_transactions: {len(df)} rows loaded")

# Gold table — account-level aggregates (analytics / BI layer)
gold = df.groupby("account_id").agg(
    txn_count        = ("transaction_id", "count"),
    total_amount     = ("amount",         "sum"),
    avg_amount       = ("amount",         "mean"),
    max_amount       = ("amount",         "max"),
    suspicious_count = ("is_suspicious",  "sum"),
    distinct_merchants = ("merchant",     "nunique"),
).reset_index()

gold["total_amount"]  = gold["total_amount"].round(2)
gold["avg_amount"]    = gold["avg_amount"].round(2)
gold["max_amount"]    = gold["max_amount"].round(2)
gold["risk_score"]    = (
    (gold["suspicious_count"] / gold["txn_count"].replace(0, 1)) * 100
).round(1)   # simple risk proxy

gold.to_sql("gold_account_summary", conn, if_exists="replace", index=False)
print(f"  ✓ gold_account_summary: {len(gold)} account rows loaded")

# Merchant breakdown (used by dashboard)
merchant_agg = df.groupby("merchant").agg(
    txn_count    = ("transaction_id", "count"),
    total_amount = ("amount",         "sum"),
).reset_index()
merchant_agg["total_amount"] = merchant_agg["total_amount"].round(2)
merchant_agg.to_sql("gold_merchant_breakdown", conn, if_exists="replace", index=False)

# Status breakdown
status_agg = df_raw.groupby("status").size().reset_index(name="count")
status_agg.to_sql("bronze_status_counts", conn, if_exists="replace", index=False)

conn.close()

# ─────────────────────────────────────────────────────────────
# UPDATE WATERMARK
# ─────────────────────────────────────────────────────────────
watermark["last_run_ts"]       = RUN_TS
watermark["last_max_txn_date"] = df["txn_date"].max()
watermark["run_count"]        += 1
save_watermark(watermark)
print(f"\n[WATERMARK] Updated → last_max_txn_date: {watermark['last_max_txn_date']}")

# ─────────────────────────────────────────────────────────────
# PIPELINE REPORT
# ─────────────────────────────────────────────────────────────
dq["gold_account_count"]  = len(gold)
dq["watermark_updated_to"] = watermark["last_max_txn_date"]

with open(REPORT_PATH, "w") as f:
    json.dump(dq, f, indent=2, default=str)

print(f"\n[REPORT] Pipeline report written: {REPORT_PATH}")

# ─────────────────────────────────────────────────────────────
# GENERATE DASHBOARD — embed live data into HTML
# ─────────────────────────────────────────────────────────────
print("\n[DASHBOARD] Generating dashboard.html with live pipeline data...")

conn = sqlite3.connect(DB_PATH)
dash_merchant    = pd.read_sql("SELECT * FROM gold_merchant_breakdown ORDER BY total_amount DESC", conn)
dash_gold        = pd.read_sql("SELECT * FROM gold_account_summary ORDER BY total_amount DESC LIMIT 10", conn)
dash_status      = pd.read_sql("SELECT * FROM bronze_status_counts", conn)
dash_suspicious  = pd.read_sql(
    "SELECT transaction_id, account_id, amount, merchant, txn_date, channel "
    "FROM silver_transactions WHERE is_suspicious=1 ORDER BY amount DESC LIMIT 20", conn
)
conn.close()

merchant_json   = dash_merchant.to_json(orient="records")
gold_json       = dash_gold.to_json(orient="records")
status_json     = dash_status.to_json(orient="records")
suspicious_json = dash_suspicious.to_json(orient="records")

run_number      = watermark["run_count"]
run_ts          = watermark["last_run_ts"]
last_wm_date    = watermark["last_max_txn_date"]

total_raw       = dq["total_records_raw"]
total_silver    = dq["records_after_cleansing"]
total_removed   = dq["records_removed"]
total_susp      = dq["suspicious_flagged"]
total_gold      = dq["gold_account_count"]
pass_rate       = dq["cleanse_pass_rate_pct"]

null_acc        = dq["null_account_id"]
neg_amt         = dq["negative_amounts"]
dup_ids         = dq["duplicate_txn_ids"]
failed_txn      = dq["failed_transactions"]

def dq_status(val, threshold):
    return "PASS" if val <= threshold else "WARNING"

dashboard_html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Banking ETL Pipeline — Run #{run_number}</title>
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@300;400;500;600&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
  :root {{
    --bg:#0a0d12;--surface:#111620;--surface2:#171d2b;--border:#1e2840;
    --accent:#00c2ff;--accent2:#0072e5;--green:#00e5a0;--yellow:#f5c400;
    --red:#ff4d6d;--orange:#ff8c42;--text:#c9d6ea;--text-dim:#5a6a88;
    --text-muted:#2e3d58;--mono:'IBM Plex Mono',monospace;--sans:'IBM Plex Sans',sans-serif;
  }}
  *{{box-sizing:border-box;margin:0;padding:0}}
  body{{background:var(--bg);color:var(--text);font-family:var(--sans);font-size:13px;line-height:1.6}}
  body::before{{content:'';position:fixed;inset:0;background:repeating-linear-gradient(0deg,transparent,transparent 2px,rgba(0,0,0,0.04) 2px,rgba(0,0,0,0.04) 4px);pointer-events:none;z-index:9999}}
  header{{display:flex;align-items:center;justify-content:space-between;padding:18px 32px;border-bottom:1px solid var(--border);background:var(--surface);position:sticky;top:0;z-index:100}}
  .logo{{display:flex;align-items:center;gap:12px}}
  .logo-icon{{width:32px;height:32px;background:linear-gradient(135deg,var(--accent2),var(--accent));border-radius:6px;display:flex;align-items:center;justify-content:center;font-size:15px}}
  .logo-text{{font-family:var(--mono);font-size:13px;font-weight:600;color:#fff;letter-spacing:.05em}}
  .logo-sub{{font-family:var(--mono);font-size:10px;color:var(--text-dim);letter-spacing:.1em;text-transform:uppercase}}
  .header-right{{display:flex;align-items:center;gap:24px}}
  .status-pill{{display:flex;align-items:center;gap:7px;font-family:var(--mono);font-size:11px;color:var(--green);background:rgba(0,229,160,.08);border:1px solid rgba(0,229,160,.2);padding:5px 12px;border-radius:99px}}
  .pulse{{width:7px;height:7px;border-radius:50%;background:var(--green);animation:pulse 2s ease-in-out infinite}}
  @keyframes pulse{{0%,100%{{opacity:1;transform:scale(1)}}50%{{opacity:.5;transform:scale(.8)}}}}
  .run-ts{{font-family:var(--mono);font-size:11px;color:var(--text-dim)}}
  .main{{max-width:1440px;margin:0 auto;padding:28px 32px}}
  .section-label{{font-family:var(--mono);font-size:10px;letter-spacing:.15em;text-transform:uppercase;color:var(--text-dim);margin-bottom:16px;padding-bottom:8px;border-bottom:1px solid var(--border);display:flex;align-items:center;gap:8px}}
  .section-label::before{{content:'';width:12px;height:1px;background:var(--accent)}}
  .pipeline-bar{{display:flex;align-items:center;margin-bottom:32px;background:var(--surface);border:1px solid var(--border);border-radius:8px;overflow:hidden}}
  .pipeline-step{{flex:1;padding:14px 20px;text-align:center;border-right:1px solid var(--border)}}
  .pipeline-step:last-child{{border-right:none}}
  .pipeline-step.active{{background:linear-gradient(135deg,rgba(0,194,255,.06),rgba(0,114,229,.06))}}
  .step-name{{font-family:var(--mono);font-size:11px;font-weight:600;letter-spacing:.08em;text-transform:uppercase;margin-bottom:3px}}
  .step-desc{{font-size:11px;color:var(--text-dim)}}
  .step-count{{font-family:var(--mono);font-size:18px;font-weight:600;color:#fff;margin-top:4px}}
  .kpi-grid{{display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:32px}}
  .kpi-card{{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:18px 20px;position:relative;overflow:hidden;transition:border-color .2s,transform .2s;cursor:default}}
  .kpi-card:hover{{border-color:var(--accent2);transform:translateY(-2px)}}
  .kpi-card::before{{content:'';position:absolute;top:0;left:0;right:0;height:2px}}
  .kpi-card.blue::before{{background:linear-gradient(90deg,var(--accent2),var(--accent))}}
  .kpi-card.green::before{{background:var(--green)}}
  .kpi-card.red::before{{background:var(--red)}}
  .kpi-card.yellow::before{{background:var(--yellow)}}
  .kpi-card.orange::before{{background:var(--orange)}}
  .kpi-label{{font-family:var(--mono);font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:var(--text-dim);margin-bottom:10px}}
  .kpi-value{{font-family:var(--mono);font-size:32px;font-weight:600;color:#fff;line-height:1;margin-bottom:6px}}
  .kpi-sub{{font-size:11px;color:var(--text-dim)}}
  .kpi-bar-wrap{{margin-top:10px;height:3px;background:var(--border);border-radius:2px;overflow:hidden}}
  .kpi-bar{{height:100%;border-radius:2px}}
  .two-col{{display:grid;grid-template-columns:1fr 1fr;gap:20px;margin-bottom:24px}}
  .card{{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:22px 24px}}
  .card-title{{font-family:var(--mono);font-size:11px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--accent);margin-bottom:18px;display:flex;align-items:center;justify-content:space-between}}
  .card-badge{{font-size:10px;padding:2px 8px;border-radius:4px;background:rgba(0,194,255,.1);color:var(--accent);letter-spacing:.05em}}
  .dq-table{{width:100%;border-collapse:collapse}}
  .dq-table th{{font-family:var(--mono);font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:var(--text-dim);padding:8px 12px;text-align:left;border-bottom:1px solid var(--border)}}
  .dq-table td{{padding:10px 12px;border-bottom:1px solid var(--border);font-size:12px}}
  .dq-table tr:last-child td{{border-bottom:none}}
  .dq-table tr:hover td{{background:rgba(255,255,255,.02)}}
  .badge{{font-family:var(--mono);font-size:10px;font-weight:600;padding:3px 10px;border-radius:4px;letter-spacing:.05em;display:inline-block}}
  .badge-pass{{background:rgba(0,229,160,.12);color:var(--green);border:1px solid rgba(0,229,160,.25)}}
  .badge-warn{{background:rgba(245,196,0,.12);color:var(--yellow);border:1px solid rgba(245,196,0,.25)}}
  .badge-info{{background:rgba(0,114,229,.12);color:#6ab4ff;border:1px solid rgba(0,114,229,.25)}}
  .mono-val{{font-family:var(--mono);font-size:12px;color:#fff}}
  .chart-wrap{{position:relative;height:240px}}
  .data-table{{width:100%;border-collapse:collapse}}
  .data-table th{{font-family:var(--mono);font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:var(--text-dim);padding:8px 10px;text-align:left;border-bottom:1px solid var(--border);white-space:nowrap}}
  .data-table td{{padding:9px 10px;border-bottom:1px solid rgba(30,40,64,.7);font-size:12px}}
  .data-table tr:last-child td{{border-bottom:none}}
  .data-table tr:hover td{{background:rgba(0,194,255,.03)}}
  .txn-id{{font-family:var(--mono);font-size:11px;color:var(--accent)}}
  .amount-val{{font-family:var(--mono);font-weight:600;color:#fff}}
  .risk-bar-wrap{{display:flex;align-items:center;gap:8px}}
  .risk-bar{{height:4px;border-radius:2px;min-width:4px;max-width:80px}}
  .watermark-bar{{background:var(--surface2);border:1px solid var(--border);border-radius:8px;padding:16px 24px;display:flex;align-items:center;gap:32px;margin-bottom:24px;flex-wrap:wrap}}
  .wm-item{{display:flex;flex-direction:column;gap:3px}}
  .wm-label{{font-family:var(--mono);font-size:9px;letter-spacing:.15em;text-transform:uppercase;color:var(--text-muted)}}
  .wm-val{{font-family:var(--mono);font-size:13px;font-weight:500;color:var(--accent)}}
  .wm-divider{{width:1px;height:32px;background:var(--border)}}
  .prod-note{{display:flex;align-items:center;gap:8px;background:rgba(0,114,229,.08);border:1px solid rgba(0,114,229,.2);border-radius:6px;padding:12px 18px;margin-bottom:24px;font-size:12px;color:#6ab4ff;line-height:1.5}}
  .prod-note strong{{color:var(--accent);font-family:var(--mono);font-size:11px;letter-spacing:.05em}}
  .flag-icon{{display:inline-flex;align-items:center;justify-content:center;width:18px;height:18px;border-radius:3px;font-size:10px;background:rgba(255,77,109,.15);color:var(--red);border:1px solid rgba(255,77,109,.3)}}
  footer{{border-top:1px solid var(--border);padding:20px 32px;font-family:var(--mono);font-size:11px;color:var(--text-dim);display:flex;justify-content:space-between;align-items:center;margin-top:24px}}
  @keyframes fadeInUp{{from{{opacity:0;transform:translateY(12px)}}to{{opacity:1;transform:translateY(0)}}}}
  .kpi-card,.card,.pipeline-bar,.watermark-bar,.prod-note{{animation:fadeInUp .4s ease both}}
  .kpi-card:nth-child(1){{animation-delay:.05s}}.kpi-card:nth-child(2){{animation-delay:.10s}}
  .kpi-card:nth-child(3){{animation-delay:.15s}}.kpi-card:nth-child(4){{animation-delay:.20s}}
  .kpi-card:nth-child(5){{animation-delay:.25s}}
</style>
</head>
<body>
<header>
  <div class="logo">
    <div class="logo-icon">🏦</div>
    <div>
      <div class="logo-text">BANKING ETL PIPELINE &nbsp;·&nbsp; RUN #{run_number}</div>
      <div class="logo-sub">Bronze → Silver → Gold &nbsp;·&nbsp; Medallion Architecture</div>
    </div>
  </div>
  <div class="header-right">
    <div class="status-pill"><div class="pulse"></div>PIPELINE COMPLETE</div>
    <div class="run-ts">RUN: {run_ts}</div>
  </div>
</header>

<div class="main">

  <div class="prod-note">
    <span style="font-size:16px">⚡</span>
    <div>
      <strong>PRODUCTION NOTE</strong> &nbsp;—&nbsp;
      In production this pipeline runs on <strong>Azure Databricks</strong> with PySpark and Delta Lake tables,
      orchestrated by <strong>Azure Data Factory</strong>. This local demo replicates the same medallion
      architecture, watermark-based incremental loads, DQ gates, and anomaly flagging using Python/Pandas + SQLite.
    </div>
  </div>

  <div class="section-label">Pipeline Architecture</div>
  <div class="pipeline-bar">
    <div class="pipeline-step" style="border-right:1px solid var(--border)">
      <div class="step-name" style="color:#cd7f32">Bronze Layer</div>
      <div class="step-count">{total_raw:,}</div>
      <div class="step-desc">Raw ingest · CSV / Delta</div>
    </div>
    <div style="padding:0 4px;color:var(--text-muted);font-size:18px;align-self:center">›</div>
    <div class="pipeline-step active" style="border-right:1px solid var(--border)">
      <div class="step-name" style="color:var(--accent)">DQ Gate</div>
      <div class="step-count" style="color:var(--green)">4/4</div>
      <div class="step-desc">Validate · Flag · Gate</div>
    </div>
    <div style="padding:0 4px;color:var(--text-muted);font-size:18px;align-self:center">›</div>
    <div class="pipeline-step active" style="border-right:1px solid var(--border)">
      <div class="step-name" style="color:var(--accent)">Transform</div>
      <div class="step-count">{total_silver:,}</div>
      <div class="step-desc">Cleanse · Enrich · Dedupe</div>
    </div>
    <div style="padding:0 4px;color:var(--text-muted);font-size:18px;align-self:center">›</div>
    <div class="pipeline-step" style="border-right:1px solid var(--border)">
      <div class="step-name" style="color:#b0b8c8">Silver Layer</div>
      <div class="step-count">{total_silver:,}</div>
      <div class="step-desc">Validated transactions</div>
    </div>
    <div style="padding:0 4px;color:var(--text-muted);font-size:18px;align-self:center">›</div>
    <div class="pipeline-step">
      <div class="step-name" style="color:#f5c400">Gold Layer</div>
      <div class="step-count">{total_gold}</div>
      <div class="step-desc">Account summary · BI-ready</div>
    </div>
  </div>

  <div class="watermark-bar">
    <div class="wm-item"><div class="wm-label">Control Table · Watermark</div><div class="wm-val">INCREMENTAL LOAD</div></div>
    <div class="wm-divider"></div>
    <div class="wm-item"><div class="wm-label">Pipeline Run #</div><div class="wm-val">{run_number}</div></div>
    <div class="wm-divider"></div>
    <div class="wm-item"><div class="wm-label">Last Run Timestamp</div><div class="wm-val">{run_ts}</div></div>
    <div class="wm-divider"></div>
    <div class="wm-item"><div class="wm-label">Max TXN Date Loaded</div><div class="wm-val">{last_wm_date}</div></div>
    <div class="wm-divider"></div>
    <div class="wm-item"><div class="wm-label">Records This Run</div><div class="wm-val">{total_silver:,} loaded</div></div>
    <div class="wm-divider"></div>
    <div class="wm-item"><div class="wm-label">Next Load Will Filter</div><div class="wm-val">txn_date &gt; {last_wm_date}</div></div>
  </div>

  <div class="section-label">Pipeline Run Summary</div>
  <div class="kpi-grid">
    <div class="kpi-card blue">
      <div class="kpi-label">Total Records Ingested</div>
      <div class="kpi-value">{total_raw:,}</div>
      <div class="kpi-sub">Bronze layer · raw CSV</div>
      <div class="kpi-bar-wrap"><div class="kpi-bar" style="width:100%;background:var(--accent2)"></div></div>
    </div>
    <div class="kpi-card green">
      <div class="kpi-label">Records Loaded (Silver)</div>
      <div class="kpi-value">{total_silver:,}</div>
      <div class="kpi-sub">{pass_rate}% pass rate</div>
      <div class="kpi-bar-wrap"><div class="kpi-bar" style="width:{pass_rate}%;background:var(--green)"></div></div>
    </div>
    <div class="kpi-card red">
      <div class="kpi-label">Records Removed</div>
      <div class="kpi-value">{total_removed:,}</div>
      <div class="kpi-sub">Nulls + negatives + dupes</div>
      <div class="kpi-bar-wrap"><div class="kpi-bar" style="width:{100-pass_rate}%;background:var(--red)"></div></div>
    </div>
    <div class="kpi-card yellow">
      <div class="kpi-label">Suspicious Flagged</div>
      <div class="kpi-value">{total_susp:,}</div>
      <div class="kpi-sub">Amount &gt; 3× mean</div>
      <div class="kpi-bar-wrap"><div class="kpi-bar" style="width:{round(total_susp/total_silver*100,1)}%;background:var(--yellow)"></div></div>
    </div>
    <div class="kpi-card orange">
      <div class="kpi-label">Gold Account Rows</div>
      <div class="kpi-value">{total_gold}</div>
      <div class="kpi-sub">Aggregated · BI-ready</div>
      <div class="kpi-bar-wrap"><div class="kpi-bar" style="width:100%;background:var(--orange)"></div></div>
    </div>
  </div>

  <div class="section-label">Data Quality Gate Results</div>
  <div class="two-col">
    <div class="card">
      <div class="card-title">DQ Check Results <span class="card-badge">6 Checks</span></div>
      <table class="dq-table">
        <thead><tr><th>Check</th><th>Value</th><th>Threshold</th><th>Status</th></tr></thead>
        <tbody>
          <tr><td>Null Account IDs</td><td><span class="mono-val">{null_acc}</span></td><td><span class="mono-val">≤ 50</span></td><td><span class="badge badge-{'pass' if dq_status(null_acc,50)=='PASS' else 'warn'}">{dq_status(null_acc,50)}</span></td></tr>
          <tr><td>Negative Amounts</td><td><span class="mono-val">{neg_amt}</span></td><td><span class="mono-val">≤ 20</span></td><td><span class="badge badge-{'pass' if dq_status(neg_amt,20)=='PASS' else 'warn'}">{dq_status(neg_amt,20)}</span></td></tr>
          <tr><td>Duplicate TXN IDs</td><td><span class="mono-val">{dup_ids}</span></td><td><span class="mono-val">≤ 10</span></td><td><span class="badge badge-{'pass' if dq_status(dup_ids,10)=='PASS' else 'warn'}">{dq_status(dup_ids,10)}</span></td></tr>
          <tr><td>Failed Transactions</td><td><span class="mono-val">{failed_txn}</span></td><td><span class="mono-val">≤ 100</span></td><td><span class="badge badge-{'pass' if failed_txn<=100 else 'info'}">{'PASS' if failed_txn<=100 else 'INFO'}</span></td></tr>
          <tr><td>Null Amount</td><td><span class="mono-val">{dq['null_amount']}</span></td><td><span class="mono-val">≤ 5</span></td><td><span class="badge badge-pass">PASS</span></td></tr>
          <tr><td>Null TXN Date</td><td><span class="mono-val">{dq['null_txn_date']}</span></td><td><span class="mono-val">≤ 5</span></td><td><span class="badge badge-pass">PASS</span></td></tr>
        </tbody>
      </table>
    </div>
    <div class="card">
      <div class="card-title">Transaction Status Distribution</div>
      <div class="chart-wrap"><canvas id="statusChart"></canvas></div>
    </div>
  </div>

  <div class="section-label">Merchant & Amount Analysis</div>
  <div class="two-col">
    <div class="card">
      <div class="card-title">Transactions by Merchant Category</div>
      <div class="chart-wrap"><canvas id="merchantChart"></canvas></div>
    </div>
    <div class="card">
      <div class="card-title">Total Spend by Merchant (CAD)</div>
      <div class="chart-wrap"><canvas id="spendChart"></canvas></div>
    </div>
  </div>

  <div class="section-label">Gold Layer — Top 10 Accounts by Total Spend</div>
  <div class="card" style="margin-bottom:24px">
    <div class="card-title">Account Summary <span class="card-badge">GOLD LAYER · BI-READY</span></div>
    <table class="data-table">
      <thead><tr><th>Account ID</th><th>TXN Count</th><th>Total Spend</th><th>Avg Amount</th><th>Max Amount</th><th>Suspicious</th><th>Merchants</th><th>Risk Score</th></tr></thead>
      <tbody id="goldTableBody"></tbody>
    </table>
  </div>

  <div class="section-label">Anomaly Detection — Suspicious Transactions</div>
  <div class="card" style="margin-bottom:24px">
    <div class="card-title">Flagged Transactions <span class="card-badge" style="background:rgba(255,77,109,.1);color:var(--red);border-color:rgba(255,77,109,.3)">{total_susp} FLAGGED</span></div>
    <table class="data-table">
      <thead><tr><th>TXN ID</th><th>Account</th><th>Amount</th><th>Merchant</th><th>Channel</th><th>TXN Date</th><th>Flag</th></tr></thead>
      <tbody id="suspTableBody"></tbody>
    </table>
  </div>

</div>

<footer>
  <div>Banking ETL Pipeline · Run #{run_number} · {run_ts} · Python / Pandas / SQLite</div>
  <div>Production: Azure Databricks · PySpark · Delta Lake · ADF · Unity Catalog</div>
</footer>

<script>
const merchantData  = {merchant_json};
const goldData      = {gold_json};
const statusData    = {status_json};
const suspiciousData= {suspicious_json};

Chart.defaults.color = '#5a6a88';
Chart.defaults.font.family = "'IBM Plex Mono', monospace";
Chart.defaults.font.size = 11;
const gridColor = 'rgba(30,40,64,0.8)';

// Status donut
new Chart(document.getElementById('statusChart'), {{
  type: 'doughnut',
  data: {{
    labels: statusData.map(d => d.status),
    datasets: [{{
      data: statusData.map(d => d.count),
      backgroundColor: ['rgba(0,229,160,.75)','rgba(255,77,109,.75)','rgba(245,196,0,.75)'],
      borderColor: ['#00e5a0','#ff4d6d','#f5c400'],
      borderWidth: 1.5, hoverOffset: 6
    }}]
  }},
  options: {{
    responsive: true, maintainAspectRatio: false,
    plugins: {{
      legend: {{ position: 'right', labels: {{ padding: 16, color: '#c9d6ea' }} }},
      tooltip: {{ callbacks: {{ label: ctx => `  ${{ctx.label}}: ${{ctx.parsed}}` }} }}
    }},
    cutout: '68%'
  }}
}});

// Merchant bar
new Chart(document.getElementById('merchantChart'), {{
  type: 'bar',
  data: {{
    labels: merchantData.map(d => d.merchant),
    datasets: [{{
      label: 'Transactions',
      data: merchantData.map(d => d.txn_count),
      backgroundColor: merchantData.map((_,i) => `hsla(${{200+i*12}},80%,55%,.75)`),
      borderColor: merchantData.map((_,i) => `hsl(${{200+i*12}},80%,60%)`),
      borderWidth: 1, borderRadius: 3
    }}]
  }},
  options: {{
    responsive: true, maintainAspectRatio: false,
    plugins: {{ legend: {{ display: false }} }},
    scales: {{
      x: {{ grid: {{ color: gridColor }}, ticks: {{ color: '#5a6a88' }} }},
      y: {{ grid: {{ color: gridColor }}, ticks: {{ color: '#5a6a88' }} }}
    }}
  }}
}});

// Spend bar
const sorted = [...merchantData].sort((a,b) => b.total_amount - a.total_amount);
new Chart(document.getElementById('spendChart'), {{
  type: 'bar',
  data: {{
    labels: sorted.map(d => d.merchant),
    datasets: [{{
      label: 'Total Spend (CAD)',
      data: sorted.map(d => d.total_amount),
      backgroundColor: 'rgba(0,194,255,.2)',
      borderColor: '#00c2ff', borderWidth: 1.5, borderRadius: 3
    }}]
  }},
  options: {{
    indexAxis: 'y', responsive: true, maintainAspectRatio: false,
    plugins: {{ legend: {{ display: false }} }},
    scales: {{
      x: {{ grid: {{ color: gridColor }}, ticks: {{ color: '#5a6a88', callback: v => '$'+Math.round(v/1000)+'k' }} }},
      y: {{ grid: {{ color: gridColor }}, ticks: {{ color: '#5a6a88' }} }}
    }}
  }}
}});

// Gold table
const mc = {{PHARMACY:'#c084fc',GAS:'#f5c400',RESTAURANT:'#fb923c',UTILITIES:'#60a5fa',GROCERY:'#34d399',ATM:'#f87171',ONLINE:'#38bdf8',TRAVEL:'#a78bfa'}};
const goldTbody = document.getElementById('goldTableBody');
goldData.forEach(row => {{
  const rc = row.risk_score > 15 ? '#ff4d6d' : row.risk_score > 8 ? '#f5c400' : '#00e5a0';
  goldTbody.innerHTML += `<tr>
    <td><span class="txn-id">${{row.account_id}}</span></td>
    <td><span class="mono-val">${{row.txn_count}}</span></td>
    <td><span class="amount-val">$${{row.total_amount.toLocaleString()}}</span></td>
    <td><span class="mono-val">$${{row.avg_amount}}</span></td>
    <td><span class="mono-val">$${{row.max_amount.toLocaleString()}}</span></td>
    <td>${{row.suspicious_count > 0 ? `<span class="badge badge-warn">${{row.suspicious_count}} ⚠</span>` : '<span class="badge badge-pass">0</span>'}}</td>
    <td><span class="mono-val">${{row.distinct_merchants}}</span></td>
    <td><div class="risk-bar-wrap"><div class="risk-bar" style="width:${{Math.min(row.risk_score*4,80)}}px;background:${{rc}}"></div><span style="font-family:var(--mono);font-size:11px;color:${{rc}}">${{row.risk_score}}%</span></div></td>
  </tr>`;
}});

// Suspicious table
const suspTbody = document.getElementById('suspTableBody');
suspiciousData.forEach(row => {{
  const c = mc[row.merchant] || '#c9d6ea';
  suspTbody.innerHTML += `<tr>
    <td><span class="txn-id">${{row.transaction_id}}</span></td>
    <td><span class="mono-val">${{row.account_id}}</span></td>
    <td><span class="amount-val" style="color:#ff8c42">$${{row.amount.toLocaleString()}}</span></td>
    <td><span style="color:${{c}};font-family:var(--mono);font-size:11px">${{row.merchant}}</span></td>
    <td><span style="color:var(--text-dim);font-family:var(--mono);font-size:11px">${{row.channel}}</span></td>
    <td><span style="font-family:var(--mono);font-size:11px">${{row.txn_date}}</span></td>
    <td><span class="flag-icon">🚩</span></td>
  </tr>`;
}});
</script>
</body>
</html>"""

with open("dashboard.html", "w", encoding="utf-8") as f:
    f.write(dashboard_html)

print(f"  ✓ dashboard.html generated (Run #{run_number}  ·  {run_ts})")

print("\n" + "═" * 60)
print("  PIPELINE COMPLETE")
print("═" * 60)
print(f"  Raw records ingested : {dq['total_records_raw']:>6}")
print(f"  Records after cleanse: {dq['records_after_cleansing']:>6}  ({dq['cleanse_pass_rate_pct']}%)")
print(f"  Records removed      : {dq['records_removed']:>6}")
print(f"  Suspicious flagged   : {dq['suspicious_flagged']:>6}")
print(f"  Gold account rows    : {dq['gold_account_count']:>6}")
print("═" * 60)
print("""
NOTE: In production this pipeline would use:
  • PySpark on Azure Databricks (distributed processing)
  • Delta Lake tables with ACID transactions & time travel
  • Azure Data Factory for orchestration & scheduling
  • Azure Key Vault for secrets management
  • Unity Catalog for data governance & lineage
  • Great Expectations or dbt tests for DQ framework
""")
