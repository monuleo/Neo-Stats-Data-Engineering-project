# Retail Data Engineering Pipeline — ABC Retail Solutions

**Author:** MONU L · mol22aiml@cmrit.ac.in

An end-to-end **PySpark + Delta Lake** pipeline that ingests messy multi-source retail
transaction data, cleans and conforms it against a trusted product dimension, protects
customer PII, computes business KPIs, and produces a curated dataset for a **Power BI**
dashboard. Built for the NeoStats Data Engineering use case.

**Architecture:** Medallion — Bronze (raw) → Silver (cleaned) → Gold (curated + KPIs).

---

## Results at a glance

| KPI | Value |
|-----|-------|
| Total Net Revenue | **₹ 1,163,993,285** |
| Distinct Transactions (after de-dup) | 8,000 |
| Revenue-Eligible Transactions | 7,914 |
| Units Sold | 23,596 |
| Average Order Value | ₹ 147,080.27 |
| Distinct Customers | 1,960 |
| Average Discount | 22.43% |
| Failed-Payment Rate | 6.17% |

Top categories: **Electronics 57.9%**, Furniture 20.9%, Home Appliances 19.7%, Clothing 1.5%.
Top products: **Laptop, Sofa, Phone** (~64% of revenue combined).

---

## What the pipeline does

1. **Bronze** — reads the three Excel sheets, unions both transaction sources as raw all-text
   rows with lineage (`source_sheet`, `ingested_at`). No cleaning.
2. **Silver** — fixes all eight data-quality problems (see below), hashes PII, and quarantines
   invalid rows into a `rejected_records` table. Runs automated quality gates.
3. **Gold** — builds the curated fact table (with pre-computed `net_revenue`) and the KPI tables,
   and exports `PowerBI/curated_data.csv`.

### The 8 data-quality problems handled
| # | Problem | Fix |
|---|---------|-----|
| 1 | 494 duplicate `transaction_id`s (each a failed+successful retry pair) | keep the successful record; log the failed attempt |
| 2 | 809 missing `price` | back-fill from `product_details` via `product_id` |
| 3 | invalid `quantity` (down to −2) | exclude `quantity ≤ 0` from revenue; quarantine |
| 4 | 12 `category` variants | overwrite with canonical value from the dimension |
| 5 | 30 `product_name` variants | overwrite with canonical value from the dimension |
| 6 | mixed date formats (datetime + `MM-DD-YYYY`) | parse both into one ISO date |
| 7 | failed payments | exclude from revenue; keep failure rate as a metric |
| 8 | exposed `email` / `phone` / `customer_name` | SHA-256 salted hashing, clear-text dropped |

> **Revenue rule (assumption):** `net_revenue = price × quantity × (1 − discount)`, counted only
> where `payment_status = 'successful'` AND `quantity > 0`, using the back-filled price.

---

## Repository layout

```
retail-data-engineering/
├── README.md / requirements.txt
├── data/
│   ├── USECASE_-_Data_Engineering.xlsx   # READ-ONLY raw source (do not edit)
│   └── instructions.docx                 # official NeoStats brief
├── Code/
│   ├── retail_pipeline.ipynb             # primary artifact (clean, documented)
│   └── retail_pipeline.py                # script form of the notebook
├── Documentation/
│   ├── Project_Documentation.docx        # full write-up (diagrams, insights, etc.)
│   └── diagrams/                         # architecture / data_flow / data_model (.png + .mmd)
├── PowerBI/
│   ├── curated_data.csv                  # gold fact table for Power BI
│   ├── *.csv                             # pre-aggregated KPI tables + kpi_overview
│   ├── DASHBOARD_BUILD_GUIDE.md          # 4-page build guide with exact DAX
│   └── screenshots/                      # add dashboard screenshots + .pbix here
└── lake/
    ├── bronze/ silver/ gold/             # Delta Lake tables
    └── pipeline.log                      # full run log
```

---

## How to run

### Prerequisites
- **Python 3.10+**
- **Java 8/11/17** runtime (JDK **17** recommended — Spark 3.5 does **not** support Java 21+)
- On **Windows**: Hadoop `winutils.exe` + `hadoop.dll`

### 1. Install Python dependencies
```powershell
pip install -r requirements.txt
```

### 2. Provide a Spark-compatible Java + Hadoop (one-time)
The notebook **auto-discovers** the JDK and Hadoop. It checks (in order) the
`SPARK_JDK17_HOME` / `JAVA17_HOME` env vars, a supported `JAVA_HOME`, and common install
locations including a project-local copy under `D:\tools`. To set it up the same way as the
build machine:

```powershell
# JDK 17 (portable zip is fine — no admin needed)
#   download Temurin 17 and extract to D:\tools\jdk17\jdk-17...   (or set SPARK_JDK17_HOME)
# Hadoop winutils for Windows
#   place winutils.exe + hadoop.dll in D:\tools\hadoop\bin        (or set HADOOP_HOME)
```
> On this build machine the system drive was nearly full, so PySpark/Delta were installed to
> `D:\tools\sparklibs` and the JDK/Hadoop to `D:\tools`. The notebook adds `D:\tools\sparklibs`
> to `sys.path` and pins all Spark scratch/ivy/warehouse dirs to `D:\tools\tmp` automatically.
> If you `pip install pyspark delta-spark` normally, that side-load is simply skipped.

### 3. Run the pipeline
Either open the notebook and **Run All**:
```
Code/retail_pipeline.ipynb
```
or run the script:
```powershell
python Code/retail_pipeline.py
```
Outputs land in `lake/` (Delta tables + `pipeline.log`) and `PowerBI/` (curated CSV + KPI CSVs).
The run ends by printing a self-check of every requirement.

> **Note on shutdown messages:** on Windows, Spark may print a harmless
> `ERROR ShutdownHookManager: Exception while deleting Spark temp dir` *after* the pipeline has
> finished and `spark.stop()` has run. This is a known Spark-on-Windows quirk (it cannot delete a
> JAR still held by the JVM) and does **not** affect any output.

### 4. Build the dashboard
Follow **`PowerBI/DASHBOARD_BUILD_GUIDE.md`** using `PowerBI/curated_data.csv`, then save the
`.pbix` and screenshots into `PowerBI/`.

---

## Design choices (the short version)
- **PySpark + medallion** so the exact same code scales from this laptop to an Azure
  Databricks / Fabric cluster (the brief's recommended cloud option) with no rewrite.
- **Delta Lake** for ACID storage, schema enforcement, and time travel across the layers.
- **Dimension-driven cleaning** — product name/category/price are repaired from the trusted
  `product_details` table via `product_id`, not by hand-maintained string maps.
- **PII by hashing** — one-way, salted, deterministic; analytics can still count/segment
  customers but can never recover their identity.
- **Governance** — full row-accounting, a `rejected_records` table with reasons, automated
  quality gates, and structured logging at every layer.

The raw Excel workbook in `data/` is treated as **read-only** and is never modified by the
pipeline.

See `Documentation/Project_Documentation.docx` for the full write-up.
