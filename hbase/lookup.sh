#!/usr/bin/env bash
# Looks up the risk score of one URL and of its host in HBase (demo for the presentation).
# The HBase shell prints "Took X seconds" after every command: that is the lookup time.
#
#   bash hbase/lookup.sh 'http://paypal-verify.xyz/login.php'
#
# The URL must be written exactly as it is in the dataset (the row key is its MD5).
set -euo pipefail

URL=$1
KEY=$(printf '%s' "$URL" | md5sum | cut -d' ' -f1)

# host the same way as features/spark_features.py: drop scheme, path, user@ and :port
HOST=$(printf '%s' "$URL" | sed -E 's#^[a-zA-Z][a-zA-Z0-9+.-]*://##; s#[/?\#].*$##; s#^.*@##; s#:[0-9]*$##' \
       | tr 'A-Z' 'a-z')
if [[ $HOST =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
  DKEY=$HOST                                              # IP addresses are not reversed
else
  DKEY=$(printf '%s' "$HOST" | awk -F. '{for (i = NF; i > 0; i--) printf "%s%s", $i, (i > 1 ? "." : "")}')
fi
# registered domain (last two parts) -> prefix that matches all its subdomains
PREFIX=$(printf '%s' "$DKEY" | cut -d. -f1-2).

echo "URL:        $URL"
echo "row key:    $KEY"
echo "host key:   $DKEY"
echo
hbase shell -n <<EOF
puts "--- url_risk ---"
get 'url_risk', '$KEY'
puts "--- domain_risk (this host) ---"
get 'domain_risk', '$DKEY'
puts "--- domain_risk (all hosts under $PREFIX) ---"
scan 'domain_risk', {ROWPREFIXFILTER => '$PREFIX', LIMIT => 10}
EOF
