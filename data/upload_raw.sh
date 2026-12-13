#!/usr/bin/env bash
# Copies the downloaded raw files into /data/raw/<source>/ in HDFS (unchanged, except that the
# Tranco zip is unpacked because Spark cannot read zip files). Run inside the client container:
#   bash data/upload_raw.sh
set -euo pipefail
cd /workspace
D=downloads

put() {   # put <hdfs folder> <local files...>
  local dest=$1; shift
  hdfs dfs -mkdir -p "$dest"
  hdfs dfs -put -f "$@" "$dest/"
  echo "   $dest  <- $*"
}

python3 -c "import zipfile,sys; zipfile.ZipFile(sys.argv[1]).extractall(sys.argv[2])" \
  $D/tranco/tranco_top1m.csv.zip /tmp/tranco
put /data/raw/tranco             /tmp/tranco/*.csv
put /data/raw/kaggle             $D/kaggle/malicious_phish.csv
put /data/raw/commoncrawl        $D/commoncrawl_sampled/cc_*.csv
put /data/raw/urlhaus            $D/urlhaus/urlhaus_full.csv
put /data/raw/phishing_database  $D/phishing_database/phishing-links-ACTIVE.txt
put /data/raw/phishtank          $D/phishtank/online-valid.csv
put /data/raw/openphish          $D/openphish/feed.txt
cp $D/MANIFEST.txt /tmp/MANIFEST.txt && put /data/raw /tmp/MANIFEST.txt

echo; hdfs dfs -du -h /data/raw
