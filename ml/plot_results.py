"""Makes the charts for the report from the CSV files written by ml/train.py.

Runs anywhere with pandas + matplotlib (e.g. on your laptop, results/ is in the repo):
    pip install pandas matplotlib
    python3 ml/plot_results.py                  (reads and writes results/)

Charts:
    model_comparison.png      precision / recall / F1 / PR-AUC per model
    roc_pr_curves.png         ROC and precision-recall curves (best balancing per model)
    confusion_matrices.png
    feature_importances.png   top 15 features of the best tree model
"""
import argparse
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

NAMES = {"lr": "Logistic Regression", "rf": "Random Forest", "gbt": "GBT"}


def label(row):
    return f"{NAMES.get(row['model'], row['model'])}\n({row['balance']})"


def model_comparison(metrics, out):
    cols = ["precision", "recall", "f1", "pr_auc", "roc_auc"]
    data = metrics.set_index(metrics.apply(label, axis=1))[cols]
    ax = data.plot.bar(figsize=(10, 4.5), width=0.8, rot=0)
    ax.set_ylim(max(0, data.values.min() - 0.05), 1.0)
    ax.set_ylabel("score (malicious class)")
    ax.set_title("Model comparison on the test set")
    ax.legend(ncol=5, loc="lower center", bbox_to_anchor=(0.5, -0.32), frameon=False)
    plt.tight_layout()
    plt.savefig(out, dpi=150)
    plt.close()


def curves_from_histogram(h):
    """Turns score buckets into ROC and PR points (threshold goes from 1 down to 0)."""
    t = h.pivot_table(index="bucket", columns="label", values="count", fill_value=0) \
         .reindex(range(100), fill_value=0).sort_index(ascending=False)
    neg, pos = t.get(0, 0 * t.index), t.get(1, 0 * t.index)
    tp, fp = pos.cumsum(), neg.cumsum()
    tpr, fpr = tp / max(pos.sum(), 1), fp / max(neg.sum(), 1)
    precision = tp / (tp + fp).where(tp + fp > 0, 1)
    return fpr.values, tpr.values, tpr.values, precision.values


def roc_pr(metrics, hist, out):
    best = metrics.sort_values("pr_auc", ascending=False).groupby("model").head(1)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4.5))
    for _, r in best.iterrows():
        h = hist[(hist.model == r.model) & (hist.balance == r.balance)]
        fpr, tpr, rec, prec = curves_from_histogram(h)
        name = f"{NAMES.get(r.model, r.model)} ({r.balance})"
        a1.plot(fpr, tpr, label=f"{name}, AUC {r.roc_auc:.3f}")
        a2.plot(rec, prec, label=f"{name}, AUC {r.pr_auc:.3f}")
    a1.plot([0, 1], [0, 1], "--", color="grey", linewidth=0.8)
    a1.set(xlabel="false positive rate", ylabel="true positive rate (recall)", title="ROC curve")
    a2.set(xlabel="recall", ylabel="precision", title="Precision-recall curve", ylim=(0, 1.02))
    a1.legend(fontsize=8)
    a2.legend(fontsize=8, loc="lower left")
    plt.tight_layout()
    plt.savefig(out, dpi=150)
    plt.close()


def confusion(cms, out):
    n = len(cms)
    cols = min(n, 3)
    rows = (n + cols - 1) // cols
    fig, axes = plt.subplots(rows, cols, figsize=(3.6 * cols, 3.3 * rows), squeeze=False)
    for ax, (_, r) in zip(axes.flat, cms.iterrows()):
        m = [[r.tn, r.fp], [r.fn, r.tp]]
        ax.imshow(m, cmap="Blues")
        for i in range(2):
            for j in range(2):
                v = m[i][j]
                ax.text(j, i, f"{v:,}", ha="center", va="center",
                        color="white" if v > max(map(max, m)) / 2 else "black")
        ax.set_xticks([0, 1], ["benign", "malicious"])
        ax.set_yticks([0, 1], ["benign", "malicious"])
        ax.set(xlabel="predicted", ylabel="actual", title=label(r).replace("\n", " "))
    for ax in list(axes.flat)[n:]:
        ax.axis("off")
    plt.tight_layout()
    plt.savefig(out, dpi=150)
    plt.close()


def importances(metrics, imp, out):
    trees = metrics[metrics.model.isin(["rf", "gbt"])]
    if trees.empty:
        return
    r = trees.sort_values("pr_auc", ascending=False).iloc[0]
    top = imp[(imp.model == r.model) & (imp.balance == r.balance)] \
        .sort_values("value", ascending=False).head(15).iloc[::-1]
    plt.figure(figsize=(7, 5))
    plt.barh(top.feature, top.value)
    plt.xlabel("importance")
    plt.title(f"Top features, {NAMES[r.model]} ({r.balance})")
    plt.tight_layout()
    plt.savefig(out, dpi=150)
    plt.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", default="results")
    args = parser.parse_args()
    r = args.results

    metrics = pd.read_csv(f"{r}/model_metrics.csv")
    model_comparison(metrics, f"{r}/model_comparison.png")
    roc_pr(metrics, pd.read_csv(f"{r}/score_histogram.csv"), f"{r}/roc_pr_curves.png")
    confusion(pd.read_csv(f"{r}/confusion_matrices.csv"), f"{r}/confusion_matrices.png")
    importances(metrics, pd.read_csv(f"{r}/feature_importances.csv"), f"{r}/feature_importances.png")

    print(metrics[["model", "balance", "precision", "recall", "f1", "roc_auc", "pr_auc",
                   "train_seconds"]].to_string(index=False))
    print(f"\ncharts saved in {r}/: " + ", ".join(sorted(f for f in os.listdir(r) if f.endswith(".png"))))


if __name__ == "__main__":
    main()
