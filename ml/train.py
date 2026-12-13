"""Model training and evaluation (Aftandil).

Reads the feature table, trains Logistic Regression, Random Forest and
Gradient-Boosted Trees in Spark MLlib (each with and without class weights),
evaluates them on a test set and saves the best model to HDFS.

    spark-submit ml/train.py --input /data/features
    spark-submit ml/train.py --input /data/features --sample 0.1 --models lr,rf   (quick test)

Splitting: URLs are split 80/20 by DOMAIN (a hash of the domain decides the side),
so all URLs of one domain are either in train or in test, never both. The hash
does not depend on the label, so both sides keep about the same class ratio
(printed below so we can check it).

Outputs:
    /models/best_model              best Pipeline (TLD encoding + features + classifier)
    /models/best_model_info         one JSON row: model name, version, metrics, params
    results/model_metrics.csv       one row per model and balancing method
    results/confusion_matrices.csv
    results/feature_importances.csv
    results/score_histogram.csv     scores in 100 buckets, used to draw ROC / PR curves
(the CSV files are also copied to /results in HDFS)
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, SQLTransformer, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# use the same feature list as the feature job, so the two never get out of sync
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from features.spark_features import FEATURE_COLUMNS  # noqa: E402

# is_https is always 0 on the clean data (URLs have no scheme, see README), so it is left out
EXCLUDED = {"is_https"}
MODEL_FEATURES = [c for c in FEATURE_COLUMNS if c not in EXCLUDED]

TOP_TLDS = 50          # TLDs outside the 50 most common ones become "other"
SEED = 42

# small hyperparameter grids, tried on a sample of the training data
GRIDS = {
    "lr": [{"regParam": r} for r in (0.0, 0.001, 0.01)],
    "rf": [{"numTrees": n, "maxDepth": d} for n in (30, 50) for d in (8, 10)],
    "gbt": [{"maxIter": i, "maxDepth": d} for i in (30, 50) for d in (4, 5)],
}
DEFAULTS = {"lr": {"regParam": 0.001}, "rf": {"numTrees": 50, "maxDepth": 10},
            "gbt": {"maxIter": 50, "maxDepth": 5}}
NAMES = {"lr": "Logistic Regression", "rf": "Random Forest", "gbt": "Gradient-Boosted Trees"}


# ---------------------------------------------------------------------------
# data
# ---------------------------------------------------------------------------
def domain_col():
    """Registered domain, roughly: the last two parts of the host (www.a.example.com -> example.com).
    IP addresses are kept whole. (Not exact for e.g. .co.uk, but good enough for the split.)"""
    return F.when(F.col("is_ip") == 1, F.col("host")).otherwise(F.substring_index("host", ".", -2))


def load_data(spark, path, sample):
    df = spark.read.parquet(path)
    if sample < 1.0:
        df = df.sample(fraction=sample, seed=SEED)
    df = df.withColumn("domain", domain_col())
    # bucket 0..99 from a hash of the domain: < 80 -> train, otherwise test
    df = df.withColumn("bucket", F.pmod(F.xxhash64("domain"), F.lit(100)))
    return df.select("domain", "bucket", "tld", *MODEL_FEATURES, F.col("label").cast("double"))


def add_class_weights(train, test):
    """weight = n / (2 * n_class), so both classes count the same in total."""
    counts = {int(r["label"]): r["count"] for r in train.groupBy("label").count().collect()}
    n = sum(counts.values())
    w = {c: n / (2.0 * k) for c, k in counts.items()}
    expr = F.when(F.col("label") == 1.0, w.get(1, 1.0)).otherwise(w.get(0, 1.0))
    return train.withColumn("weight", expr), test.withColumn("weight", F.lit(1.0)), w


def print_split(train, test):
    print(f"\n{'set':<6}{'benign':>12}{'malicious':>12}{'% malicious':>14}")
    for name, d in (("train", train), ("test", test)):
        c = {int(r["label"]): r["count"] for r in d.groupBy("label").count().collect()}
        b, m = c.get(0, 0), c.get(1, 0)
        print(f"{name:<6}{b:>12,}{m:>12,}{100.0 * m / max(b + m, 1):>13.1f}%")
    overlap = train.select("domain").distinct().join(test.select("domain").distinct(), "domain").count()
    print(f"domains in both train and test: {overlap} (should be 0)\n")


# ---------------------------------------------------------------------------
# pipeline
# ---------------------------------------------------------------------------
def make_classifier(kind, params, weighted):
    common = {"featuresCol": "features", "labelCol": "label", **params}
    if weighted:
        common["weightCol"] = "weight"
    if kind == "lr":
        return LogisticRegression(maxIter=100, **common)
    if kind == "rf":
        return RandomForestClassifier(seed=SEED, **common)
    return GBTClassifier(seed=SEED, **common)


def make_pipeline(top_tlds, clf):
    tld_list = ", ".join("'" + t.replace("'", "") + "'" for t in top_tlds)
    group_tld = SQLTransformer(statement=(
        f"SELECT *, CASE WHEN tld IN ({tld_list}) THEN tld ELSE 'other' END AS tld_group FROM __THIS__"))
    indexer = StringIndexer(inputCol="tld_group", outputCol="tld_index", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["tld_index"], outputCols=["tld_vec"], handleInvalid="keep")
    assembler = VectorAssembler(inputCols=MODEL_FEATURES + ["tld_vec"], outputCol="features")
    return Pipeline(stages=[group_tld, indexer, encoder, assembler, clf])


def with_score(predictions):
    """Adds score = probability of the malicious class."""
    return predictions.withColumn("score", vector_to_array("probability")[1])


def pr_auc(model, data):
    ev = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label", metricName="areaUnderPR")
    return ev.evaluate(with_score(model.transform(data)))


def tune(kind, weighted, train, top_tlds, fraction):
    """Tries every setting in GRIDS[kind] on a sample of the training data and returns the best.
    The sample is split by domain again (bucket 0-63 fit, 64-79 validate), like the main split."""
    if fraction <= 0:
        return DEFAULTS[kind]
    sample = train.sample(fraction=fraction, seed=SEED).cache()
    fit_part = sample.filter(F.col("bucket") < 64)
    val_part = sample.filter(F.col("bucket") >= 64)
    best, best_score = None, -1.0
    for params in GRIDS[kind]:
        model = make_pipeline(top_tlds, make_classifier(kind, params, weighted)).fit(fit_part)
        score = pr_auc(model, val_part)
        print(f"   tuning {kind} {params}: validation PR-AUC {score:.4f}")
        if score > best_score:
            best, best_score = params, score
    sample.unpersist()
    return best


# ---------------------------------------------------------------------------
# evaluation
# ---------------------------------------------------------------------------
def evaluate(model, test):
    pred = with_score(model.transform(test)).select("label", "prediction", "score").cache()

    ev = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label")
    roc_auc = ev.evaluate(pred, {ev.metricName: "areaUnderROC"})
    pr = ev.evaluate(pred, {ev.metricName: "areaUnderPR"})

    cm = {(int(r["label"]), int(r["prediction"])): r["count"]
          for r in pred.groupBy("label", "prediction").count().collect()}
    tn, fp, fn, tp = cm.get((0, 0), 0), cm.get((0, 1), 0), cm.get((1, 0), 0), cm.get((1, 1), 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0

    # score histogram (100 buckets per class) -> ROC and PR curves can be drawn later
    hist = pred.withColumn("b", F.least(F.floor(F.col("score") * 100), F.lit(99)).cast("int")) \
               .groupBy("b", "label").count().collect()
    pred.unpersist()
    return {
        "precision": precision, "recall": recall, "f1": f1,
        "accuracy": (tp + tn) / max(tp + tn + fp + fn, 1),
        "false_positive_rate": fp / (fp + tn) if fp + tn else 0.0,
        "roc_auc": roc_auc, "pr_auc": pr,
        "tn": tn, "fp": fp, "fn": fn, "tp": tp,
    }, [(r["b"], int(r["label"]), r["count"]) for r in hist]


def feature_weights(model, data):
    """Feature importances (RF / GBT) or absolute coefficients (LR), with feature names."""
    meta = model.transform(data.limit(1)).schema["features"].metadata["ml_attr"]["attrs"]
    names = {a["idx"]: a["name"] for group in meta.values() for a in group}
    clf = model.stages[-1]
    if hasattr(clf, "featureImportances"):
        values, kind = clf.featureImportances.toArray(), "importance"
    else:
        values, kind = [abs(v) for v in clf.coefficients.toArray()], "abs_coefficient"
    pairs = sorted(((names.get(i, f"f{i}"), float(v)) for i, v in enumerate(values)),
                   key=lambda p: -p[1])
    return kind, pairs


# ---------------------------------------------------------------------------
# output
# ---------------------------------------------------------------------------
def write_csv(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def copy_to_hdfs(files, hdfs_dir):
    try:
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", *files, hdfs_dir], check=True)
        print(f"copied results to {hdfs_dir} in HDFS")
    except (OSError, subprocess.CalledProcessError) as e:
        print(f"(could not copy results to HDFS: {e})")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/data/features")
    parser.add_argument("--model-dir", default="/models")
    parser.add_argument("--results", default="results", help="local folder for the CSV files")
    parser.add_argument("--hdfs-results", default="/results")
    parser.add_argument("--models", default="lr,rf,gbt")
    parser.add_argument("--balance", default="none,weighted", help="none, weighted, or both")
    parser.add_argument("--sample", type=float, default=1.0, help="use only this fraction of the data")
    parser.add_argument("--tune-fraction", type=float, default=0.1,
                        help="fraction of the training data used for tuning (0 = no tuning, use defaults)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("train_models").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.results, exist_ok=True)
    start_all = time.time()

    df = load_data(spark, args.input, args.sample)
    train = df.filter(F.col("bucket") < 80)
    test = df.filter(F.col("bucket") >= 80)
    train, test, weights = add_class_weights(train, test)
    train, test = train.cache(), test.cache()
    print_split(train, test)
    print(f"class weights: benign {weights.get(0, 1):.3f}, malicious {weights.get(1, 1):.3f}")

    top_tlds = [r["tld"] for r in train.groupBy("tld").count()
                .orderBy(F.desc("count")).limit(TOP_TLDS).collect()]

    metric_rows, cm_rows, imp_rows, hist_rows = [], [], [], []
    best = None   # (pr_auc, name, model, info)
    metric_names = ["precision", "recall", "f1", "accuracy", "false_positive_rate", "roc_auc", "pr_auc"]

    for kind in args.models.split(","):
        for balance in args.balance.split(","):
            weighted = balance == "weighted"
            name = f"{kind}_{balance}"
            print(f">>> {NAMES[kind]} ({balance})")
            params = tune(kind, weighted, train, top_tlds, args.tune_fraction)

            t0 = time.time()
            model = make_pipeline(top_tlds, make_classifier(kind, params, weighted)).fit(train)
            train_s = time.time() - t0
            m, hist = evaluate(model, test)

            print(f"    params {params}, trained in {train_s:.1f}s")
            print("    " + ", ".join(f"{k} {m[k]:.4f}" for k in metric_names))
            print(f"    confusion matrix: TN {m['tn']}  FP {m['fp']}  FN {m['fn']}  TP {m['tp']}")

            metric_rows.append([kind, balance, json.dumps(params), round(train_s, 1)]
                               + [round(m[k], 4) for k in metric_names])
            cm_rows.append([kind, balance, m["tn"], m["fp"], m["fn"], m["tp"]])
            hist_rows += [[kind, balance, b, lab, c] for b, lab, c in hist]
            imp_kind, pairs = feature_weights(model, test)
            imp_rows += [[kind, balance, imp_kind, f, round(v, 6)] for f, v in pairs]
            print("    top features: " + ", ".join(f for f, _ in pairs[:5]))

            if best is None or m["pr_auc"] > best[0]:
                info = {"model": kind, "balance": balance, "params": json.dumps(params),
                        "version": f"{name}_{datetime.now(timezone.utc):%Y%m%d}",
                        **{k: round(m[k], 4) for k in metric_names}}
                best = (m["pr_auc"], name, model, info)

    # --- save the best model (chosen by PR-AUC, better than accuracy for imbalanced data)
    _, best_name, best_model, info = best
    best_model.write().overwrite().save(f"{args.model_dir}/best_model")
    spark.createDataFrame([info]).coalesce(1).write.mode("overwrite").json(f"{args.model_dir}/best_model_info")
    print(f"\nbest model: {best_name} (PR-AUC {info['pr_auc']}), saved to {args.model_dir}/best_model")

    r = args.results
    files = [f"{r}/model_metrics.csv", f"{r}/confusion_matrices.csv",
             f"{r}/feature_importances.csv", f"{r}/score_histogram.csv"]
    write_csv(files[0], ["model", "balance", "params", "train_seconds"] + metric_names, metric_rows)
    write_csv(files[1], ["model", "balance", "tn", "fp", "fn", "tp"], cm_rows)
    write_csv(files[2], ["model", "balance", "kind", "feature", "value"], imp_rows)
    write_csv(files[3], ["model", "balance", "bucket", "label", "count"], hist_rows)
    print(f"\n[train] done in {time.time() - start_all:.1f}s, results in {r}/")
    spark.stop()
    # copy only after spark.stop(): a second JVM (hdfs) next to the driver can run out of memory
    copy_to_hdfs(files, args.hdfs_results)


if __name__ == "__main__":
    main()
