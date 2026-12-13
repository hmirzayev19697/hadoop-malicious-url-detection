#!/usr/bin/env bash
# Looks up the risk score of one URL and of its host in HBase (demo for the presentation).
# The HBase shell prints "Took X seconds" after every command: that is the lookup time.
#
#   bash hbase/lookup.sh 'http://paypal-verify.xyz/login.php'
#
# The URL can be typed with or without http(s):// and www. (it is normalised like data/clean.py).
set -euo pipefail

RAW=$1
# Normalise the URL exactly like data/clean.py (the row key is the MD5 of the clean URL):
# drop the scheme, lowercase user@host:port, drop "www.", a trailing dot and the
# default ports 80/443, and drop a path that is only "/".
REST=$(printf '%s' "$RAW" | sed -E 's#^[[:space:]]+##; s#[[:space:]]+$##; s#^[a-zA-Z][a-zA-Z0-9+.-]*://##')
AUTH=${REST%%[/?#]*}
TAIL=${REST:${#AUTH}}
AUTH=$(printf '%s' "$AUTH" | tr 'A-Z' 'a-z' | sed -E 's#^www\.##; s#\.$##; s#:(80|443)$##')
[ "$TAIL" = "/" ] && TAIL=""
URL=$AUTH$TAIL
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

echo "URL:        $RAW"
echo "clean URL:  $URL"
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
