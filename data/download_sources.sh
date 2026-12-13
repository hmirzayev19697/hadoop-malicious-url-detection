#!/usr/bin/env bash
# Needs: pip install pyarrow
# Downloads the raw sources into downloads/<source>/ and writes
# downloads/MANIFEST.txt with the download date and size of each file.
# Run from the repo root:   bash data/download_sources.sh
set -uo pipefail

OUT=downloads
mkdir -p $OUT/tranco
UA="INFT4836-student-project/1.0"
CC_FILES=${CC_FILES:-120}         # Common Crawl index files to sample from
CC_PER_FILE=${CC_PER_FILE:-100000} # URLs per index file

get() {
  echo ">> $1"
  curl -fL --retry 5 -A "$UA" -o "$2" "$1" && echo "   saved $2" || echo "   FAILED: $1"
}

# Tranco top 1M domains (benign reference list)
get https://tranco-list.eu/top-1m.csv.zip $OUT/tranco/tranco_top1m.csv.zip

# --- malicious sources (lists only: we never open any of these URLs) ---------
mkdir -p $OUT/urlhaus $OUT/phishing_database $OUT/phishtank $OUT/openphish $OUT/kaggle
# URLhaus: the full dump needs a free abuse.ch account now; download it in the browser from
#   https://urlhaus.abuse.ch/api/#csv  and save it as downloads/urlhaus/urlhaus_full.csv
[ -f $OUT/urlhaus/urlhaus_full.csv ] || echo "   MISSING: downloads/urlhaus/urlhaus_full.csv (manual download)"
# Kaggle "Malicious URLs dataset" (needs a Kaggle login): save as downloads/kaggle/malicious_phish.csv
[ -f $OUT/kaggle/malicious_phish.csv ] || echo "   MISSING: downloads/kaggle/malicious_phish.csv (manual download)"
get https://raw.githubusercontent.com/Phishing-Database/Phishing.Database/master/phishing-links-ACTIVE.txt \
    $OUT/phishing_database/phishing-links-ACTIVE.txt
get http://data.phishtank.com/data/online-valid.csv $OUT/phishtank/online-valid.csv
get https://openphish.com/feed.txt $OUT/openphish/feed.txt

# --- Common Crawl (benign full URLs) -----------------------------------------
# One row group from each of CC_FILES index files spread over the whole index, at most
# 20 URLs per domain (a single index file only covers one alphabetical slice of hosts).
CRAWL=${CRAWL:-CC-MAIN-2026-47}
python3 data/sample_commoncrawl.py --out $OUT/commoncrawl_sampled --crawl "$CRAWL" \
  --files "$CC_FILES" --per-file "$CC_PER_FILE"

{ echo "Downloaded on $(date -u '+%Y-%m-%d %H:%M UTC')"; echo "Common Crawl crawl: $CRAWL"
  find $OUT -type f ! -name MANIFEST.txt ! -name .DS_Store -exec ls -lh {} \; | awk '{print $5"\t"$NF}'; } > $OUT/MANIFEST.txt
cat $OUT/MANIFEST.txt
