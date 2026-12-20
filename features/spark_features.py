"""Spark feature extraction (Basam).

Reads the clean URLs (url, label, source) and writes one row per URL with all
the lexical features plus the label, as Parquet.

    spark-submit features/spark_features.py --input /data/clean --output /data/features

Only built-in Spark SQL functions are used (no Python UDFs) because UDFs are
much slower on big data. The column names are listed in FEATURE_COLUMNS below.
"""
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# TLDs that are cheap/free and used a lot for phishing and malware
SUSPICIOUS_TLDS = ["xyz", "top", "tk", "ml", "ga", "cf", "gq", "club", "online", "site",
                   "info", "buzz", "icu", "work", "live", "click", "link", "rest", "fit", "cn", "ru"]

# words that phishing URLs like to use
KEYWORDS = ["login", "verify", "secure", "account", "update", "bank", "signin",
            "confirm", "password", "paypal", "webscr", "ebayisapi", "free", "lucky"]


def count_str(col, s):
    """How many times the text s appears in col (no overlaps)."""
    return ((F.length(col) - F.length(F.replace(col, F.lit(s), F.lit("")))) / len(s)).cast("int")


def count_regex(col, pattern):
    """How many characters of col match the one-character regex pattern."""
    return F.length(col) - F.length(F.regexp_replace(col, pattern, ""))


def add_features(df):
    url = F.col("url")

    # --- split the URL into parts -------------------------------------------
    # rest = URL without "http://" / "https://" (or any other scheme)
    df = df.withColumn("_rest", F.regexp_replace(url, r"^[a-zA-Z][a-zA-Z0-9+.\-]*://", ""))
    # authority = everything before the first / ? or #   (user@host:port)
    df = df.withColumn("_authority", F.regexp_extract("_rest", r"^([^/?#]*)", 1))
    # remove "user:pass@" from the front
    df = df.withColumn("_hostport", F.regexp_replace("_authority", r"^.*@", ""))
    # remove ":port" from the end -> host
    df = df.withColumn("host", F.lower(F.regexp_replace("_hostport", r":[0-9]*$", "")))
    df = df.withColumn("_path", F.regexp_extract("_rest", r"^[^/?#]*([^?#]*)", 1))
    df = df.withColumn("_query", F.regexp_extract(url, r"\?([^#]*)", 1))

    # --- length features ---------------------------------------------------
    df = df.withColumn("url_length", F.length(url)) \
           .withColumn("host_length", F.length("host")) \
           .withColumn("path_length", F.length("_path")) \
           .withColumn("query_length", F.length("_query"))

    # --- count features ----------------------------------------------------
    df = df.withColumn("num_dots", count_regex(url, r"\.")) \
           .withColumn("num_hyphens", count_regex(url, "-")) \
           .withColumn("num_digits", count_regex(url, "[0-9]")) \
           .withColumn("num_at", count_regex(url, "@")) \
           .withColumn("num_question", count_regex(url, r"\?")) \
           .withColumn("num_equals", count_regex(url, "=")) \
           .withColumn("num_percent", count_regex(url, "%")) \
           .withColumn("num_double_slash", count_str(F.col("_rest"), "//")) \
           .withColumn("num_subdomains", F.greatest(count_regex(F.col("host"), r"\.") - 1, F.lit(0))) \
           .withColumn("num_params", F.when(F.col("query_length") > 0,
                                            count_regex(F.col("_query"), "&") + 1).otherwise(0))

    # --- flags (0 or 1) ----------------------------------------------------
    df = df.withColumn("is_ip", F.col("host").rlike(r"^[0-9]{1,3}(\.[0-9]{1,3}){3}$").cast("int")) \
           .withColumn("is_https", F.lower(url).startswith("https://").cast("int")) \
           .withColumn("has_port", F.col("_hostport").rlike(":[0-9]+$").cast("int"))

    # TLD = last part of the host ("ip" for IP addresses, "none" if there is no dot)
    df = df.withColumn("tld", F.when(F.col("is_ip") == 1, "ip")
                               .when(~F.col("host").contains("."), "none")
                               .otherwise(F.substring_index("host", ".", -1)))
    df = df.withColumn("suspicious_tld", F.col("tld").isin(SUSPICIOUS_TLDS).cast("int"))

    # --- keywords ----------------------------------------------------------
    lower_url = F.lower(url)
    kw_total = F.lit(0)
    for kw in KEYWORDS:
        kw_total = kw_total + count_str(lower_url, kw)
    df = df.withColumn("keyword_count", kw_total)

    # --- ratios and entropy ------------------------------------------------
    df = df.withColumn("digit_ratio", F.when(F.col("url_length") > 0,
                                             F.col("num_digits") / F.col("url_length")).otherwise(0.0))
    df = df.withColumn("special_char_ratio", F.when(F.col("url_length") > 0,
                       count_regex(url, "[^a-zA-Z0-9]") / F.col("url_length")).otherwise(0.0))

    # Shannon entropy of the host characters: -sum(p * log2(p))
    # done with Spark's built-in array functions so we don't need a UDF
    df = df.withColumn("_chars", F.split("host", "(?!$)"))
    df = df.withColumn("host_entropy", F.when(F.col("host_length") == 0, 0.0).otherwise(F.expr("""
        aggregate(array_distinct(_chars), 0D, (acc, c) ->
            acc - (size(filter(_chars, x -> x = c)) / host_length)
                * log2(size(filter(_chars, x -> x = c)) / host_length))
    """)))

    # drop the helper columns (they start with _)
    return df.drop(*[c for c in df.columns if c.startswith("_")])


FEATURE_COLUMNS = [
    "url_length", "host_length", "path_length", "query_length",
    "num_dots", "num_hyphens", "num_digits", "num_at", "num_question", "num_equals",
    "num_percent", "num_double_slash", "num_subdomains", "num_params",
    "is_ip", "is_https", "has_port", "suspicious_tld", "keyword_count",
    "digit_ratio", "special_char_ratio", "host_entropy",
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/data/clean", help="clean Parquet with url, label, source")
    parser.add_argument("--output", default="/data/features", help="where to write the features (Parquet)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("spark_features").getOrCreate()
    start = time.time()

    df = spark.read.parquet(args.input)
    features = add_features(df).select("url", "host", "tld", *FEATURE_COLUMNS, "label", "source")
    features.write.mode("overwrite").parquet(args.output)

    seconds = time.time() - start
    rows = spark.read.parquet(args.output).count()
    print(f"[spark_features] {rows} rows written to {args.output} in {seconds:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
