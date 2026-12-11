#!/usr/bin/env bash
# Downloads the raw sources into downloads/<source>/ and writes
# downloads/MANIFEST.txt with the download date and size of each file.
# Run from the repo root:   bash data/download_sources.sh
set -uo pipefail

OUT=downloads
mkdir -p $OUT/tranco $OUT/commoncrawl
UA="INFT4836-student-project/1.0"
CC_FILES=${CC_FILES:-1}
CC_MAX_URLS=${CC_MAX_URLS:-1000000}

get() {
  echo ">> $1"
  curl -fL --retry 5 -A "$UA" -o "$2" "$1" && echo "   saved $2" || echo "   FAILED: $1"
}

# Tranco top 1M domains (benign reference list)
get https://tranco-list.eu/top-1m.csv.zip $OUT/tranco/tranco_top1m.csv.zip

# Common Crawl (benign full URLs) - one file of the columnar URL index
CRAWL=$(curl -fsS https://index.commoncrawl.org/collinfo.json \
        | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["id"])')
echo ">> Common Crawl crawl: $CRAWL"
curl -fsS https://data.commoncrawl.org/crawl-data/$CRAWL/cc-index-table.paths.gz \
  | gunzip | grep 'subset=warc' | head -n "$CC_FILES" > $OUT/commoncrawl/paths.txt
while read -r p; do
  get "https://data.commoncrawl.org/$p" "$OUT/commoncrawl/$(basename "$p")"
done < $OUT/commoncrawl/paths.txt

python3 - "$OUT/commoncrawl" "$CC_MAX_URLS" <<'EOF'
import sys, glob, random, pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow.csv as pcsv
folder, limit = sys.argv[1], int(sys.argv[2])
parts = []
for f in sorted(glob.glob(f"{folder}/*.parquet")):
    t = pq.read_table(f, columns=["url", "fetch_status", "content_mime_detected"])
    t = t.filter(pc.and_(pc.equal(t["fetch_status"], 200),
                         pc.equal(t["content_mime_detected"], "text/html")))
    parts.append(t.select(["url"]))
t = pa.concat_tables(parts)
idx = random.Random(42).sample(range(t.num_rows), min(limit, t.num_rows))
t = t.take(pa.array(idx))
pcsv.write_csv(t, f"{folder}/commoncrawl_urls.csv")
print(f"   wrote {t.num_rows:,} Common Crawl URLs to {folder}/commoncrawl_urls.csv")
EOF
rm -f $OUT/commoncrawl/*.parquet

{ echo "Downloaded on $(date -u '+%Y-%m-%d %H:%M UTC')"; echo "Common Crawl crawl: $CRAWL"
  find $OUT -type f ! -name MANIFEST.txt ! -name .DS_Store -exec ls -lh {} \; | awk '{print $5"\t"$NF}'; } > $OUT/MANIFEST.txt
cat $OUT/MANIFEST.txt
