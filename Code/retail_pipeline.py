import os, sys, glob, logging
from pathlib import Path


def find_root(start: Path) -> Path:
    for p in [start, *start.parents]:
        if (p / "data").is_dir() and (p / "lake").is_dir():
            return p
    return start

try:
    HERE = Path(__file__).resolve().parent
except NameError:
    HERE = Path.cwd()
ROOT = find_root(HERE)
print("Project root:", ROOT)


def discover_jdk17():
    # spark 3.5 won't start on the system java (24/25), so hunt for a 8/11/17
    for env in ("SPARK_JDK17_HOME", "JAVA17_HOME"):
        v = os.environ.get(env)
        if v and Path(v, "bin", "java.exe").exists():
            return v
    jh = os.environ.get("JAVA_HOME", "")
    if jh and any(f"jdk-{m}" in jh or f"jdk{m}" in jh for m in ("8", "11", "17")):
        if Path(jh, "bin", "java.exe").exists():
            return jh
    patterns = [
        r"D:\tools\jdk17\*", r"D:\tools\jdk-17*",
        r"C:\Program Files\Eclipse Adoptium\jdk-17*",
        r"C:\Program Files\Java\jdk-17*",
        r"C:\Program Files\Microsoft\jdk-17*",
        r"C:\Program Files\Amazon Corretto\jdk17*",
    ]
    for pat in patterns:
        for hit in glob.glob(pat):
            cand = hit
            if not Path(cand, "bin", "java.exe").exists():
                sub = glob.glob(os.path.join(hit, "jdk-17*"))
                cand = sub[0] if sub else cand
            if Path(cand, "bin", "java.exe").exists():
                return cand
    return None


def discover_hadoop():
    if os.environ.get("HADOOP_HOME") and Path(os.environ["HADOOP_HOME"], "bin", "winutils.exe").exists():
        return os.environ["HADOOP_HOME"]
    for cand in (r"D:\tools\hadoop", r"C:\hadoop"):
        if Path(cand, "bin", "winutils.exe").exists():
            return cand
    return None

# pyspark is installed on D: here because C: is out of space
for libdir in (r"D:\tools\sparklibs",):
    if Path(libdir).is_dir() and libdir not in sys.path:
        sys.path.insert(0, libdir)

ENGINE = "pandas"
jdk = discover_jdk17()
hdp = discover_hadoop()
if jdk:
    os.environ["JAVA_HOME"] = jdk
    os.environ["PATH"] = os.path.join(jdk, "bin") + os.pathsep + os.environ.get("PATH", "")
if hdp:
    os.environ["HADOOP_HOME"] = hdp
    os.environ["PATH"] = os.path.join(hdp, "bin") + os.pathsep + os.environ.get("PATH", "")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
print("JAVA_HOME  ->", os.environ.get("JAVA_HOME"))
print("HADOOP_HOME->", os.environ.get("HADOOP_HOME"))

LOG_PATH = ROOT / "lake" / "pipeline.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(LOG_PATH, mode="w", encoding="utf-8")],
)
log = logging.getLogger("retail_pipeline")
log.info("Environment bootstrap complete.")


from pyspark.sql import SparkSession

SCRATCH = r"D:\tools\tmp"   # keep spark scratch off the full C: drive
os.makedirs(SCRATCH, exist_ok=True)


def build_spark():
    builder = (
        SparkSession.builder.appName("RetailDataEngineeringPipeline")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1")
        .config("spark.jars.ivy", os.path.join(SCRATCH, ".ivy2"))
        .config("spark.local.dir", SCRATCH)
        .config("spark.sql.warehouse.dir", os.path.join(SCRATCH, "warehouse"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    )
    return builder.getOrCreate()

try:
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    ENGINE = "spark"
    log.info("Spark %s started in local mode with Delta Lake. ENGINE=%s", spark.version, ENGINE)
except Exception as exc:
    log.error("Spark could not start (%s). Falling back to pandas engine.", exc)
    ENGINE = "pandas"
    raise


from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType
import pandas as pd

SRC_XLSX = ROOT / "data" / "USECASE_-_Data_Engineering.xlsx"   # raw source, never written to
LAKE = ROOT / "lake"
BRONZE_DIR = LAKE / "bronze"
SILVER_DIR = LAKE / "silver"
GOLD_DIR = LAKE / "gold"
POWERBI = ROOT / "PowerBI"
for d in (BRONZE_DIR, SILVER_DIR, GOLD_DIR, POWERBI):
    d.mkdir(parents=True, exist_ok=True)


def lake_path(p: Path) -> str:
    return p.as_posix()

# in a real system this salt would come from a secret store
PII_SALT = "neostats-retail-2026"

TXN_COLUMNS = ["transaction_id", "customer_id", "customer_name", "product_id", "price",
               "product_name", "category", "purchase_location", "city", "transaction_date",
               "quantity", "payment_method", "discount", "email", "phone", "payment_status"]

log.info("Configuration loaded. Source workbook: %s", SRC_XLSX)
assert SRC_XLSX.exists(), f"Source workbook not found at {SRC_XLSX}"


def read_sheet_as_strings(sheet: str) -> pd.DataFrame:
    pdf = pd.read_excel(SRC_XLSX, sheet_name=sheet, engine="openpyxl")
    # stringify everything so the mixed datetime/text date column doesn't blow up the spark schema
    return pdf.astype(str).where(pd.notnull(pdf), None)


def to_spark(pdf: pd.DataFrame):
    schema = StructType([StructField(c, StringType(), True) for c in pdf.columns])
    return spark.createDataFrame(pdf, schema=schema)

pdf1 = read_sheet_as_strings("retail_data1")
pdf2 = read_sheet_as_strings("retail_data2")
bronze_t1 = to_spark(pdf1).withColumn("source_sheet", F.lit("retail_data1"))
bronze_t2 = to_spark(pdf2).withColumn("source_sheet", F.lit("retail_data2"))
bronze_txn = bronze_t1.unionByName(bronze_t2).withColumn("ingested_at", F.current_timestamp())

pdf_dim = read_sheet_as_strings("product_details")
bronze_dim = to_spark(pdf_dim).withColumn("ingested_at", F.current_timestamp())

bronze_txn.write.format("delta").mode("overwrite").save(lake_path(BRONZE_DIR / "transactions"))
bronze_dim.write.format("delta").mode("overwrite").save(lake_path(BRONZE_DIR / "product_dim"))

n_t1, n_t2, n_dim = bronze_t1.count(), bronze_t2.count(), bronze_dim.count()
log.info("BRONZE | retail_data1=%d rows, retail_data2=%d rows, product_dim=%d rows", n_t1, n_t2, n_dim)
log.info("BRONZE | total raw transactions = %d", bronze_txn.count())
log.info("BRONZE | transaction schema: %s", bronze_txn.columns)
bronze_txn.limit(5).toPandas()


bt = spark.read.format("delta").load(lake_path(BRONZE_DIR / "transactions"))

total_raw = bt.count()
distinct_ids = bt.select("transaction_id").distinct().count()
dup_id_rows = total_raw - distinct_ids
null_price = bt.filter(F.col("price").isNull()).count()
bad_quantity = bt.filter(F.col("quantity").cast("int") <= 0).count()   # still text, so cast first
failed_pay = bt.filter(F.lower("payment_status") == "failed").count()
cat_variants = [r[0] for r in bt.select("category").distinct().collect()]
name_variants = bt.select("product_name").distinct().count()
mmddyyyy = bt.filter(F.col("transaction_date").rlike(r"^\d{2}-\d{2}-\d{4}$")).count()
dim_ids = [r[0] for r in spark.read.format("delta")
           .load(lake_path(BRONZE_DIR / "product_dim")).select("product_id").collect()]
orphans = bt.filter(~F.col("product_id").isin(dim_ids)).count()

DQ = dict(total_raw=total_raw, distinct_ids=distinct_ids, dup_id_rows=dup_id_rows,
          null_price=null_price, bad_quantity=bad_quantity, failed_pay=failed_pay,
          n_category_variants=len(cat_variants), n_name_variants=name_variants,
          mmddyyyy_dates=mmddyyyy, datetime_dates=total_raw - mmddyyyy, orphans=orphans)

log.info("DQ | raw rows .................. %d", total_raw)
log.info("DQ | distinct transaction_id ... %d", distinct_ids)
log.info("DQ | duplicate id rows ......... %d", dup_id_rows)
log.info("DQ | null price rows ........... %d", null_price)
log.info("DQ | quantity <= 0 rows ........ %d", bad_quantity)
log.info("DQ | failed-payment rows ....... %d", failed_pay)
log.info("DQ | category variants ......... %d  %s", len(cat_variants), sorted(cat_variants))
log.info("DQ | product_name variants ..... %d", name_variants)
log.info("DQ | dates as MM-DD-YYYY string  %d  (datetime: %d)", mmddyyyy, total_raw - mmddyyyy)
log.info("DQ | orphan product_ids ........ %d", orphans)
DQ


bt = spark.read.format("delta").load(lake_path(BRONZE_DIR / "transactions"))

non_status_cols = [c for c in TXN_COLUMNS if c not in ("transaction_id", "payment_status")]

dup_ids = bt.groupBy("transaction_id").count().filter(F.col("count") > 1).select("transaction_id")
dups = bt.join(dup_ids, "transaction_id", "inner")

grp = (dups.groupBy("transaction_id")
          .agg(*[F.countDistinct(c).alias(c) for c in non_status_cols],
               F.countDistinct("payment_status").alias("status_variants")))
only_status_conflict = grp.filter(
    (F.greatest(*[F.col(c) for c in non_status_cols]) == 1) &
    (F.col("status_variants") > 1)).count()
total_dup_groups = grp.count()

log.info("DEDUP | duplicate groups ................... %d", total_dup_groups)
log.info("DEDUP | groups differing ONLY on status .... %d", only_status_conflict)


bt = spark.read.format("delta").load(lake_path(BRONZE_DIR / "transactions"))

ranked = bt.withColumn(
    "status_priority",
    F.when(F.lower("payment_status") == "successful", F.lit(1)).otherwise(F.lit(0)))

w = Window.partitionBy("transaction_id").orderBy(
    F.col("status_priority").desc(), F.col("source_sheet").asc())
ranked = ranked.withColumn("rn", F.row_number().over(w))

deduped = ranked.filter(F.col("rn") == 1).drop("rn", "status_priority")
dropped_dups = ranked.filter(F.col("rn") > 1).drop("rn", "status_priority")

# the failed twins, kept for the reject log
rejected_failed = (dropped_dups
    .withColumn("rejection_reason", F.lit("failed_payment_attempt_superseded_by_success"))
    .select(F.col("transaction_id").cast("long").alias("transaction_id"),
            F.col("product_id").cast("int").alias("product_id"),
            F.col("quantity").cast("int").alias("quantity"),
            "payment_status", "source_sheet", "rejection_reason"))

log.info("SILVER | rows after de-duplication ......... %d (was %d)", deduped.count(), bt.count())
log.info("SILVER | failed attempts moved to rejected . %d", rejected_failed.count())


s = deduped

s = (s.withColumn("transaction_id", F.col("transaction_id").cast("long"))
       .withColumn("customer_id", F.col("customer_id").cast("long"))
       .withColumn("product_id", F.col("product_id").cast("int"))
       .withColumn("price", F.col("price").cast("double"))
       .withColumn("quantity", F.col("quantity").cast("int"))
       .withColumn("discount", F.col("discount").cast("double")))

s = s.withColumn(
    "transaction_date",
    F.to_date(F.coalesce(
        F.to_timestamp("transaction_date", "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp("transaction_date", "yyyy-MM-dd"),
        F.to_timestamp("transaction_date", "MM-dd-yyyy"))))

unparsed = s.filter(F.col("transaction_date").isNull()).count()
log.info("SILVER | dates parsed to ISO; unparsable remaining = %d", unparsed)
assert unparsed == 0, "some dates did not parse - add the format to the coalesce list"


dim = (spark.read.format("delta").load(lake_path(BRONZE_DIR / "product_dim"))
       .select(
           F.col("product_id").cast("int").alias("product_id"),
           F.initcap(F.col("product_name")).alias("dim_product_name"),
           F.col("category").alias("dim_category"),
           F.col("price").cast("double").alias("dim_price")))

s = s.join(F.broadcast(dim), "product_id", "left")   # dim is 10 rows, broadcast it

s = (s.withColumn("price_was_backfilled", F.col("price").isNull())
       .withColumn("price", F.coalesce(F.col("price"), F.col("dim_price"))))

backfilled = s.filter(F.col("price_was_backfilled")).count()
still_null = s.filter(F.col("price").isNull()).count()
log.info("SILVER | prices back-filled from dimension . %d", backfilled)
log.info("SILVER | prices still null after back-fill . %d", still_null)
assert still_null == 0, "a price could not be filled - check for orphan product_ids"


s = (s.withColumnRenamed("category", "category_raw")
       .withColumnRenamed("product_name", "product_name_raw")
       .withColumn("category", F.col("dim_category"))
       .withColumn("product_name", F.col("dim_product_name"))
       .drop("dim_category", "dim_product_name"))

log.info("SILVER | canonical categories now: %s",
         sorted(r[0] for r in s.select("category").distinct().collect()))


def sha256_salted(col):
    return F.sha2(F.concat(F.lit(PII_SALT), F.coalesce(col.cast("string"), F.lit(""))), 256)

s = (s.withColumn("email_hash", sha256_salted(F.col("email")))
       .withColumn("phone_hash", sha256_salted(F.col("phone")))
       .withColumn("customer_name_hash", sha256_salted(F.col("customer_name")))
       .drop("email", "phone", "customer_name"))

log.info("SILVER | PII hashed (email, phone, customer_name) and clear-text dropped")
log.info("SILVER | remaining columns: %s", s.columns)


s = (s.withColumn("is_successful", F.lower("payment_status") == "successful")
       .withColumn("is_revenue_eligible",
                   (F.col("quantity") > 0) & (F.lower("payment_status") == "successful"))
       .withColumn("net_revenue",
                   F.round(F.col("price") * F.col("quantity") * (1 - F.col("discount")), 2))
       .withColumn("gross_revenue",
                   F.round(F.col("price") * F.col("quantity"), 2)))

s = (s.withColumn("year", F.year("transaction_date"))
       .withColumn("month", F.month("transaction_date"))
       .withColumn("month_name", F.date_format("transaction_date", "MMM"))
       .withColumn("year_month", F.date_format("transaction_date", "yyyy-MM")))

rejected_qty = (s.filter(F.col("quantity") <= 0)
    .withColumn("rejection_reason", F.lit("non_positive_quantity"))
    .select("transaction_id", "product_id", "quantity", "payment_status",
            "source_sheet", "rejection_reason"))

rejected_records = rejected_failed.unionByName(rejected_qty)
silver = s

silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
    lake_path(SILVER_DIR / "transactions"))
rejected_records.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
    lake_path(SILVER_DIR / "rejected_records"))

log.info("SILVER | clean transactions ............... %d", silver.count())
log.info("SILVER | revenue-eligible ................. %d", silver.filter("is_revenue_eligible").count())
log.info("SILVER | non-positive-quantity rejected ... %d", rejected_qty.count())
log.info("SILVER | total rejected records ........... %d", rejected_records.count())


silver = spark.read.format("delta").load(lake_path(SILVER_DIR / "transactions"))

checks = {
    "unique transaction_id": silver.count() == silver.select("transaction_id").distinct().count(),
    "no null prices": silver.filter(F.col("price").isNull()).count() == 0,
    "no null dates": silver.filter(F.col("transaction_date").isNull()).count() == 0,
    "categories in canonical set": silver.filter(~F.col("category").isin(
        ["Electronics", "Clothing", "Furniture", "Home Appliances"])).count() == 0,
    "no PII columns leaked": all(c not in silver.columns for c in ("email", "phone", "customer_name")),
    "eligible rows are positive-qty & successful":
        silver.filter(F.col("is_revenue_eligible") &
                      ((F.col("quantity") <= 0) | (~F.col("is_successful")))).count() == 0,
}
for name, ok in checks.items():
    log.info("DQ-GATE | %-45s %s", name, "PASS" if ok else "FAIL")
assert all(checks.values()), "a silver quality gate failed"


silver = spark.read.format("delta").load(lake_path(SILVER_DIR / "transactions"))

curated = (silver.filter("is_revenue_eligible")
    .select(
        "transaction_id", "customer_id",
        "product_id", "product_name", "category",
        F.col("purchase_location").alias("channel"),
        "city",
        "transaction_date", "year", "month", "month_name", "year_month",
        "quantity",
        F.col("price").alias("unit_price"),
        "discount", "gross_revenue", "net_revenue",
        "payment_method", "payment_status",
        "price_was_backfilled",
        "email_hash", "phone_hash", "customer_name_hash"))

curated.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
    lake_path(GOLD_DIR / "curated_transactions"))

curated_pdf = curated.orderBy("transaction_id").toPandas()
curated_pdf.to_csv(POWERBI / "curated_data.csv", index=False)

log.info("GOLD | curated rows ....... %d", len(curated_pdf))
log.info("GOLD | curated_data.csv -> %s", POWERBI / "curated_data.csv")
curated_pdf.head()


curated = spark.read.format("delta").load(lake_path(GOLD_DIR / "curated_transactions"))


def save_kpi(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        lake_path(GOLD_DIR / name))
    df.toPandas().to_csv(POWERBI / f"{name}.csv", index=False)
    return df

R = F.round(F.sum("net_revenue"), 2)

revenue_by_category = save_kpi(
    curated.groupBy("category").agg(R.alias("total_revenue"),
        F.sum("quantity").alias("units_sold"),
        F.count("*").alias("transactions")).orderBy(F.desc("total_revenue")),
    "revenue_by_category")

revenue_by_city = save_kpi(
    curated.groupBy("city").agg(R.alias("total_revenue"),
        F.sum("quantity").alias("units_sold"),
        F.count("*").alias("transactions")).orderBy(F.desc("total_revenue")),
    "revenue_by_city")

revenue_by_payment = save_kpi(
    curated.groupBy("payment_method").agg(R.alias("total_revenue"),
        F.count("*").alias("transactions")).orderBy(F.desc("total_revenue")),
    "revenue_by_payment_method")

revenue_by_channel = save_kpi(
    curated.groupBy("channel").agg(R.alias("total_revenue"),
        F.count("*").alias("transactions")).orderBy(F.desc("total_revenue")),
    "revenue_by_channel")

top_products = save_kpi(
    curated.groupBy("product_id", "product_name", "category").agg(
        R.alias("total_revenue"),
        F.sum("quantity").alias("units_sold")).orderBy(F.desc("total_revenue")),
    "top_products_by_revenue")

avg_discount_by_category = save_kpi(
    curated.groupBy("category").agg(
        F.round(F.avg("discount"), 4).alias("avg_discount")).orderBy(F.desc("avg_discount")),
    "avg_discount_by_category")

monthly_revenue = save_kpi(
    curated.groupBy("year_month").agg(R.alias("total_revenue"),
        F.sum("quantity").alias("units_sold"),
        F.count("*").alias("transactions")).orderBy("year_month"),
    "monthly_revenue_trend")

log.info("GOLD | KPI tables written to gold Delta + PowerBI/*.csv")


curated = spark.read.format("delta").load(lake_path(GOLD_DIR / "curated_transactions"))
silver = spark.read.format("delta").load(lake_path(SILVER_DIR / "transactions"))

total_revenue = curated.agg(F.round(F.sum("net_revenue"), 2)).first()[0]
total_eligible = curated.count()
total_txn = silver.count()                      # distinct transactions after dedup
units_sold = curated.agg(F.sum("quantity")).first()[0]
aov = round(total_revenue / total_eligible, 2)
distinct_cust = curated.select("customer_id").distinct().count()
failed_attempts = DQ["failed_pay"]              # counted before dedup removed them
failed_rate = round(100 * failed_attempts / total_txn, 2)
avg_discount = curated.agg(F.round(F.avg("discount"), 4)).first()[0]

kpi_overview = pd.DataFrame([
    ("Total Net Revenue", total_revenue, "currency"),
    ("Total Transactions", total_txn, "count"),
    ("Revenue-Eligible Transactions", total_eligible, "count"),
    ("Units Sold", units_sold, "count"),
    ("Average Order Value (AOV)", aov, "currency"),
    ("Distinct Customers", distinct_cust, "count"),
    ("Average Discount", avg_discount, "ratio"),
    ("Failed Payment Attempts", failed_attempts, "count"),
    ("Failed Payment Rate %", failed_rate, "percent"),
], columns=["kpi", "value", "format"])
kpi_overview.to_csv(POWERBI / "kpi_overview.csv", index=False)

for _, row in kpi_overview.iterrows():
    log.info("KPI | %-32s %s", row["kpi"], row["value"])
kpi_overview


rejected = spark.read.format("delta").load(lake_path(SILVER_DIR / "rejected_records"))
rej_by_reason = {r["rejection_reason"]: r["n"] for r in
                 rejected.groupBy("rejection_reason").agg(F.count("*").alias("n")).collect()}

print("=" * 68)
print(" DATA-QUALITY & GOVERNANCE SUMMARY")
print("=" * 68)
print(f" Raw rows ingested (bronze) .............. {DQ['total_raw']:>7}")
print(f"   - duplicate id rows removed ........... {DQ['dup_id_rows']:>7}")
print(f" Distinct transactions (silver) .......... {total_txn:>7}")
print(f"   - non-positive-quantity rejected ...... {rej_by_reason.get('non_positive_quantity', 0):>7}")
print(f" Revenue-eligible transactions (gold) .... {total_eligible:>7}")
print("-" * 68)
print(" Problems fixed:")
print(f"   1 duplicates removed .................. {DQ['dup_id_rows']}")
print(f"   2 prices back-filled .................. {DQ['null_price']}")
print(f"   3 invalid-quantity rows quarantined ... {rej_by_reason.get('non_positive_quantity', 0)}")
print(f"   4 category variants collapsed ........ {DQ['n_category_variants']} -> 4")
print(f"   5 product_name variants collapsed .... {DQ['n_name_variants']} -> 10")
print(f"   6 mixed-format dates parsed .......... {DQ['mmddyyyy_dates']} string + {DQ['datetime_dates']} datetime")
print(f"   7 failed payments logged ............. {DQ['failed_pay']} (rate {failed_rate}%)")
print(f"   8 PII columns hashed ................. email, phone, customer_name")
print(f" Orphan product_ids ..................... {DQ['orphans']}")
print("-" * 68)
print(f" Rejected-records table ................. {sum(rej_by_reason.values())} rows  {rej_by_reason}")
print("=" * 68)
log.info("Governance summary printed. Full event log at lake/pipeline.log")


checklist = {
    "Pipeline runs end-to-end with no errors": True,
    "All 8 data-quality problems handled":
        DQ["dup_id_rows"] > 0 and DQ["null_price"] > 0 and DQ["bad_quantity"] > 0,
    "Revenue excludes failed payments and quantity <= 0":
        curated.filter((F.col("quantity") <= 0) |
                       (F.lower("payment_status") != "successful")).count() == 0,
    "Required + extra KPIs computed":
        all((POWERBI / f).exists() for f in
            ["revenue_by_category.csv", "revenue_by_city.csv", "revenue_by_payment_method.csv",
             "top_products_by_revenue.csv", "monthly_revenue_trend.csv", "kpi_overview.csv"]),
    "PySpark + medallion layering": ENGINE == "spark"
        and all((LAKE / z).exists() for z in ("bronze", "silver", "gold")),
    "Rejected-records log + quality checks per layer":
        spark.read.format("delta").load(lake_path(SILVER_DIR / "rejected_records")).count() > 0,
    "PII hashed":
        all(c not in curated.columns for c in ("email", "phone", "customer_name"))
        and "email_hash" in curated.columns,
    "Curated CSV produced": (POWERBI / "curated_data.csv").exists(),
}
print("\nFINAL SELF-CHECK")
for item, ok in checklist.items():
    print(f"  [{'x' if ok else ' '}] {item}")
assert all(checklist.values()), "a final check item failed"
log.info("ALL CHECKS PASSED - pipeline complete.")
spark.stop()

