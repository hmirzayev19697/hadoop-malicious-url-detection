"""Cleaning job (Ayla): merges all raw sources into one labelled dataset.

    spark-submit data/clean.py                       (reads /data/raw, writes /data/clean)

Output schema (Parquet, /data/clean):
    url      normalised URL WITHOUT scheme and leading "www." (see below), e.g. example.com/login?a=1
    label    0 = benign, 1 = malicious
    source   kaggle | commoncrawl | urlhaus | phishing_database | phishtank | openphish
    scheme   http | https | ftp | none   - the original scheme, for statistics ONLY

Why the scheme is removed: 92% of the Kaggle benign URLs have no scheme at all, while
all Kaggle defacement URLs start with http:// and ~99% of the other sources have one.
A model would learn "no scheme = benign", which says nothing about real URLs. The same
holds for a leading "www." (70% of Kaggle defacement URLs, almost no other source).
So both are stripped, and the scheme column must NOT be used as a model feature.

Steps (row counts for every step are written to results/data_cleaning_log.csv):
  1. read every source into (url, label, source, prio); Kaggle's benign URLs are left out
     by default (label noise and scheme artifact, see read_sources)
  2. normalise: trim, drop URLs with spaces/control characters or > 2048 chars,
     strip scheme, lowercase the host part, strip "www.", strip a lone trailing "/",
     drop rows without a valid host
  3. remove duplicate URLs; a URL found as both benign and malicious is kept as malicious
  4. remove benign URLs whose exact host is also a malicious host (Common Crawl also
     crawls phishing pages), except on popular shared platforms (registered domain in
     the Tranco top 10k, e.g. github.io, where only one path is malicious)
  5. remove obvious label noise: malicious entries that are a whole popular site
     (e.g. "amazon.com", Tranco top 10k) and Kaggle malicious URLs on the Tranco top 1000
     (Kaggle marks e.g. 3,190 tools.ietf.org RFC pages as malicious)
  6. keep at most --max-per-host URLs per host (default 100): raw.githubusercontent.com
     alone had 153k malicious URLs, while no benign host has more than 20
  7. write /data/clean, the stratified samples /data/samples/{10,25,50,small} and the
     statistics CSVs in results/ (also copied to /results in HDFS)

Raw layout expected in HDFS (see data/upload_raw.sh):
  /data/raw/kaggle/malicious_phish.csv           url,type
  /data/raw/commoncrawl/*.csv                    url
  /data/raw/urlhaus/urlhaus_full.csv             no header, # comments, url in column 3
  /data/raw/phishing_database/*.txt              one URL per line
  /data/raw/phishtank/online-valid.csv           header, column url
  /data/raw/openphish/feed.txt                   one URL per line
  /data/raw/tranco/tranco_top1m.csv              rank,domain (no header)
"""
import argparse
import csv
import os
import subprocess

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SEED = 42
MAX_LEN = 2048
TRANCO_SHARED_TOP = 10_000
TRANCO_KAGGLE_TOP = 1_000
# lower number wins when the same URL comes from several sources of the same class
PRIORITY = {"phishtank": 1, "openphish": 2, "phishing_database": 3, "urlhaus": 4,
            "kaggle": 5, "commoncrawl": 6}


def read_sources(spark, raw, keep_kaggle_benign=False):
    def tag(df, source, label):
        return df.select(F.col("url").cast("string").alias("url"),
                         F.lit(label).cast("int").alias("label"),
                         F.lit(source).alias("source"),
                         F.lit(PRIORITY[source]).alias("prio"))

    kaggle = spark.read.csv(f"{raw}/kaggle", header=True, multiLine=True, escape='"') \
        .withColumn("type", F.lower(F.trim("type"))) \
        .filter(F.col("type").isin("benign", "phishing", "malware", "defacement"))
    if not keep_kaggle_benign:
        # Kaggle's benign URLs are dropped by default: 6.5% of them contain phishing words
        # (webscr, login, verify, ...) against 1.2% of Common Crawl, so some are mislabelled,
        # and 92% have no scheme (a source artifact). Common Crawl gives enough benign URLs.
        kaggle = kaggle.filter(F.col("type") != "benign")
    kaggle = kaggle.select("url", (F.col("type") != "benign").cast("int").alias("label"),
                           F.lit("kaggle").alias("source"), F.lit(PRIORITY["kaggle"]).alias("prio"))

    cc = tag(spark.read.csv(f"{raw}/commoncrawl", header=True), "commoncrawl", 0)
    urlhaus = tag(spark.read.csv(f"{raw}/urlhaus", comment="#", escape='"')
                  .withColumnRenamed("_c2", "url"), "urlhaus", 1)
    phishdb = tag(spark.read.text(f"{raw}/phishing_database").withColumnRenamed("value", "url"),
                  "phishing_database", 1)
    phishtank = tag(spark.read.csv(f"{raw}/phishtank", header=True, multiLine=True, escape='"'),
                    "phishtank", 1)
    openphish = tag(spark.read.text(f"{raw}/openphish").withColumnRenamed("value", "url"),
                    "openphish", 1)
    return kaggle.unionByName(cc).unionByName(urlhaus).unionByName(phishdb) \
                 .unionByName(phishtank).unionByName(openphish)


def normalise(df):
    """Returns the rows with a normalised url, the original scheme and the host; drops invalid ones."""
    u = F.regexp_replace(F.trim("url"), "&amp;", "&")   # PhishTank stores some URLs HTML-escaped
    df = df.withColumn("url", u).filter(F.col("url").isNotNull() & (F.length("url") > 0))
    # no whitespace / control characters inside a URL, and no absurdly long ones
    df = df.filter(~F.col("url").rlike(r"[\s\x00-\x1f\x7f]") & (F.length("url") <= MAX_LEN))

    scheme_re = r"^([a-zA-Z][a-zA-Z0-9+.\-]*)://"
    df = df.withColumn("scheme", F.lower(F.regexp_extract("url", scheme_re, 1)))
    df = df.withColumn("scheme", F.when(F.col("scheme") == "", "none").otherwise(F.col("scheme")))
    df = df.withColumn("_rest", F.regexp_replace("url", scheme_re, ""))

    # authority = user@host:port (everything before the first / ? #), lowercased; rest kept as is
    df = df.withColumn("_auth", F.lower(F.regexp_extract("_rest", r"^([^/?#]*)", 1)))
    df = df.withColumn("_tail", F.expr("substring(_rest, length(_auth) + 1)"))
    df = df.withColumn("_auth", F.regexp_replace("_auth", r"^www\.", ""))
    df = df.withColumn("_auth", F.regexp_replace("_auth", r"\.$", ""))          # example.com. -> example.com
    df = df.withColumn("_auth", F.regexp_replace("_auth", r":(80|443)$", ""))   # default ports
    df = df.withColumn("_tail", F.when(F.col("_tail") == "/", "").otherwise(F.col("_tail")))
    df = df.withColumn("url", F.concat("_auth", "_tail"))

    host = F.regexp_replace(F.regexp_replace("_auth", r"^.*@", ""), r":[0-9]*$", "")
    df = df.withColumn("host", host)
    is_ip = F.col("host").rlike(r"^[0-9]{1,3}(\.[0-9]{1,3}){3}$")
    # a valid host: an IPv4 address, or dot-separated labels ending in a non-numeric TLD
    valid = is_ip | F.col("host").rlike(r"^([^.\s/?#:@]+\.)+[^.\s/?#:@0-9][^.\s/?#:@]*$")
    df = df.filter(valid & (F.length("host") <= 253))
    df = df.withColumn("is_ip", is_ip)
    df = df.withColumn("reg_domain", F.when(is_ip, F.col("host"))
                       .otherwise(F.substring_index("host", ".", -2)))
    return df.select("url", "label", "source", "prio", "scheme", "host", "is_ip", "reg_domain")


def write_csv(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="/data/raw")
    ap.add_argument("--output", default="/data/clean")
    ap.add_argument("--samples", default="/data/samples")
    ap.add_argument("--results", default="results")
    ap.add_argument("--hdfs-results", default="/results")
    ap.add_argument("--max-per-host", type=int, default=100,
                    help="keep at most this many URLs per host (both classes)")
    ap.add_argument("--keep-kaggle-benign", action="store_true",
                    help="also use the Kaggle benign URLs (dropped by default, see read_sources)")
    args = ap.parse_args()

    # ~13M rows: 64 shuffle partitions keep each one small enough for 640 MB executors
    spark = SparkSession.builder.appName("clean_urls") \
        .config("spark.sql.shuffle.partitions", "64").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.results, exist_ok=True)
    log = []   # (step, source, label, rows)

    def count_by(df, step):
        for r in df.groupBy("source", "label").count().orderBy("source", "label").collect():
            log.append((step, r["source"], r["label"], r["count"]))

    raw = read_sources(spark, args.raw, args.keep_kaggle_benign).cache()
    count_by(raw, "1_raw")

    norm = normalise(raw).cache()
    count_by(norm, "2_valid_after_normalising")

    # --- 3. duplicates and label conflicts --------------------------------------
    per_url = norm.groupBy("url").agg(F.max("label").alias("max_l"), F.min("label").alias("min_l"))
    conflicts = per_url.filter(F.col("max_l") != F.col("min_l")).count()
    print(f"[clean] URLs labelled both benign and malicious: {conflicts:,} (kept as malicious)")
    # one row per URL: the malicious label wins, then the source with the best priority
    w = Window.partitionBy("url").orderBy(F.desc("label"), F.asc("prio"))
    dedup = norm.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn").cache()
    count_by(dedup, "3_after_dedup")

    # --- 4. benign URLs on hosts that are known to be malicious ------------------
    tranco = spark.read.csv(f"{args.raw}/tranco").toDF("rank", "domain") \
        .select(F.col("rank").cast("int").alias("rank"), F.lower("domain").alias("domain"))
    shared = tranco.filter(F.col("rank") <= TRANCO_SHARED_TOP).select(F.col("domain").alias("reg_domain"))
    bad_hosts = dedup.filter("label = 1").select("host", "reg_domain").distinct() \
        .join(F.broadcast(shared), "reg_domain", "left_anti").select("host")
    benign = dedup.filter("label = 0").join(bad_hosts, "host", "left_anti")
    step4 = benign.unionByName(dedup.filter("label = 1")).cache()
    count_by(step4, "4_after_benign_on_malicious_hosts")

    # --- 5. obvious label noise in the malicious lists -----------------------------
    ranked = step4.join(tranco.select(F.col("domain").alias("reg_domain"), "rank"), "reg_domain", "left")
    noise = (F.col("label") == 1) & (
        # a whole popular site listed as malicious, e.g. "amazon.com" (no subdomain, no path)
        ((F.col("url") == F.col("reg_domain")) & (F.col("rank") <= TRANCO_SHARED_TOP))
        # Kaggle (2021) marks pages of the top-1000 sites as malicious, e.g. 3,190 IETF RFCs
        | ((F.col("source") == "kaggle") & (F.col("rank") <= TRANCO_KAGGLE_TOP)))
    denoised = ranked.filter(~F.coalesce(noise, F.lit(False))).drop("rank")
    count_by(denoised, "5_after_label_noise")

    # --- 6. at most --max-per-host URLs per host (random, fixed seed) ---------------
    # Benign URLs are already capped (20 per domain in the Common Crawl sample), but a few
    # malicious hosts are huge (raw.githubusercontent.com: 153k URLs). Without a cap the model
    # learns "GitHub = malicious" and the domain-based train/test split becomes lopsided.
    wh = Window.partitionBy("host").orderBy(F.xxhash64("url", F.lit(SEED)))
    clean = denoised.withColumn("_n", F.row_number().over(wh)) \
                    .filter(F.col("_n") <= args.max_per_host).drop("_n").cache()
    count_by(clean, "6_final")

    out = clean.select("url", "label", "source", "scheme")
    out.repartition(32).write.mode("overwrite").parquet(args.output)
    clean = spark.read.parquet(args.output).cache()
    total = clean.count()
    print(f"[clean] {total:,} URLs written to {args.output}")

    # --- 5. stratified samples ---------------------------------------------------
    for pct in (10, 25, 50):
        frac = pct / 100.0
        clean.sampleBy("label", {0: frac, 1: frac}, seed=SEED) \
             .write.mode("overwrite").parquet(f"{args.samples}/{pct}")
    small = min(1.0, 50_000 / total)
    clean.sampleBy("label", {0: small, 1: small}, seed=SEED).coalesce(1) \
         .write.mode("overwrite").parquet(f"{args.samples}/small")

    # --- statistics ----------------------------------------------------------------
    r = args.results
    write_csv(f"{r}/data_cleaning_log.csv", ["step", "source", "label", "rows"], log
              + [("3_label_conflicts", "all", "both", conflicts)])

    stats = clean.withColumn("host", F.regexp_replace(F.regexp_replace(
                F.regexp_extract("url", r"^([^/?#]*)", 1), r"^.*@", ""), r":[0-9]*$", "")) \
        .withColumn("is_ip", F.col("host").rlike(r"^[0-9]{1,3}(\.[0-9]{1,3}){3}$").cast("int")) \
        .withColumn("tld", F.when(F.col("is_ip") == 1, "(ip)").otherwise(F.substring_index("host", ".", -1))) \
        .withColumn("len", F.length("url"))
    # (a normal join, not a broadcast: 1M Tranco rows are too big for 640 MB executors)
    stats = stats.withColumn("rd", F.substring_index("host", ".", -2)) \
                 .join(tranco.select(F.col("domain").alias("rd"), F.lit(1).alias("in_tranco")), "rd", "left") \
                 .fillna({"in_tranco": 0}).cache()

    # kept as separate simple aggregations: one query mixing exact distinct counts and
    # percentiles ran out of memory on the small executors
    rows = [x.asDict() for x in stats.groupBy("label").agg(
        F.count("*").alias("urls"),
        F.round(F.avg("len"), 1).alias("mean_length"),
        F.round(100 * F.avg("is_ip"), 2).alias("pct_ip_host"),
        F.round(100 * F.avg("in_tranco"), 2).alias("pct_domain_in_tranco_1m"),
        F.round(100 * F.avg((F.col("scheme") == "https").cast("int")), 2).alias("pct_https_original"),
        F.round(100 * F.avg((F.col("scheme") == "none").cast("int")), 2).alias("pct_no_scheme_original"),
    ).orderBy("label").collect()]
    pct = {x["label"]: x for x in stats.groupBy("label").agg(
        F.expr("percentile_approx(len, array(0.5, 0.9), 1000)").alias("p")).collect()}
    hosts = {x["label"]: x["count"] for x in
             stats.select("label", "host").distinct().groupBy("label").count().collect()}
    for x in rows:
        x["median_length"], x["p90_length"] = pct[x["label"]]["p"]
        x["distinct_hosts"] = hosts[x["label"]]
    cols = ["label", "urls", "mean_length", "median_length", "p90_length", "pct_ip_host",
            "pct_domain_in_tranco_1m", "pct_https_original", "pct_no_scheme_original", "distinct_hosts"]
    write_csv(f"{r}/data_stats_by_class.csv", cols, [[x[c] for c in cols] for x in rows])

    src = stats.groupBy("source", "label").count().orderBy("label", F.desc("count")).collect()
    write_csv(f"{r}/data_counts_by_source.csv", ["source", "label", "urls"],
              [(x["source"], x["label"], x["count"]) for x in src])

    tld_rows = []
    for lab in (0, 1):
        n = stats.filter(F.col("label") == lab).count()
        for x in stats.filter(F.col("label") == lab).groupBy("tld").count() \
                      .orderBy(F.desc("count")).limit(20).collect():
            tld_rows.append((lab, x["tld"], x["count"], round(100.0 * x["count"] / n, 2)))
    write_csv(f"{r}/data_top_tlds.csv", ["label", "tld", "urls", "pct_of_class"], tld_rows)

    hist = stats.withColumn("bucket", F.least(F.floor(F.col("len") / 10) * 10, F.lit(300))) \
                .groupBy("label", "bucket").count().orderBy("label", "bucket").collect()
    write_csv(f"{r}/data_length_histogram.csv", ["label", "length_from", "urls"],
              [(x["label"], x["bucket"], x["count"]) for x in hist])

    files = [f"{r}/{n}" for n in ("data_cleaning_log.csv", "data_stats_by_class.csv",
                                  "data_counts_by_source.csv", "data_top_tlds.csv",
                                  "data_length_histogram.csv")]
    try:
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", args.hdfs_results], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", *files, args.hdfs_results], check=True)
    except (OSError, subprocess.CalledProcessError) as e:
        print(f"(could not copy statistics to HDFS: {e})")

    for x in rows:
        print(f"[clean] label {x['label']}: {x['urls']:,} URLs, median length {x['median_length']}, "
              f"{x['pct_ip_host']}% IP hosts, {x['distinct_hosts']:,} hosts")
    spark.stop()


if __name__ == "__main__":
    main()
