"""Scores every URL with the best model and prepares the rows for HBase (Aftandil).

    spark-submit hbase/score_urls.py --features /data/features --out /tmp/hbase

Writes two tab-separated text folders in HDFS, which hbase/load_to_hbase.sh then
loads into HBase with ImportTsv:

  <out>/url_risk      row key = MD5 of the URL
                      url, score, label, model
  <out>/domain_risk   row key = reversed host (www.example.com -> com.example.www),
                      so all subdomains of one domain sit next to each other
                      max_score, avg_score, num_urls, num_malicious, label, model

score = probability that the URL is malicious (0..1), label = 1 if score >= 0.5.
A domain's label is 1 if any of its URLs is predicted malicious (max_score >= 0.5).
"""
import argparse

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--features", default="/data/features")
    parser.add_argument("--model-dir", default="/models")
    parser.add_argument("--out", default="/tmp/hbase")
    parser.add_argument("--sample", type=float, default=1.0, help="score only this fraction of the URLs")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("score_urls").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    model = PipelineModel.load(f"{args.model_dir}/best_model")
    version = spark.read.json(f"{args.model_dir}/best_model_info").first()["version"]
    print(f"[score_urls] model version: {version}")

    df = spark.read.parquet(args.features)
    if args.sample < 1.0:
        df = df.sample(fraction=args.sample, seed=42)
    # a tab or newline would break the TSV format (same rule as mapreduce/export_tsv.py)
    df = df.filter(~F.col("url").rlike("[\t\r\n]"))

    scored = model.transform(df) \
        .withColumn("score", vector_to_array("probability")[1]) \
        .select("url", "host", "is_ip", "score", F.col("prediction").cast("int").alias("pred")) \
        .cache()

    # --- url_risk ------------------------------------------------------------
    url_rows = scored.select(F.concat_ws("\t",
        F.md5("url"), F.col("url"), F.format_number("score", 6), F.col("pred").cast("string"),
        F.lit(version)).alias("value"))
    url_rows.write.mode("overwrite").text(f"{args.out}/url_risk")

    # --- domain_risk ---------------------------------------------------------
    reversed_host = F.when(F.col("is_ip") == 1, F.col("host")) \
                     .otherwise(F.array_join(F.reverse(F.split("host", r"\.")), "."))
    domains = scored.filter(F.col("host") != "") \
        .groupBy("host", "is_ip") \
        .agg(F.max("score").alias("max_score"), F.avg("score").alias("avg_score"),
             F.count("*").alias("num_urls"), F.sum("pred").alias("num_malicious")) \
        .withColumn("key", reversed_host)
    domain_rows = domains.select(F.concat_ws("\t",
        F.col("key"), F.format_number("max_score", 6), F.format_number("avg_score", 6),
        F.col("num_urls").cast("string"), F.col("num_malicious").cast("string"),
        (F.col("max_score") >= 0.5).cast("int").cast("string"), F.lit(version)).alias("value"))
    domain_rows.write.mode("overwrite").text(f"{args.out}/domain_risk")

    n_urls = scored.count()
    n_mal = scored.filter(F.col("pred") == 1).count()
    n_domains = domains.count()
    print(f"[score_urls] {n_urls:,} URLs scored ({n_mal:,} predicted malicious), "
          f"{n_domains:,} domains, written to {args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
