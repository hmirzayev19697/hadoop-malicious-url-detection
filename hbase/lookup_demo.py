"""Measures HBase lookup speed from Python (optional, needs the HBase Thrift server).

Takes N row keys from url_risk, then gets them one by one and reports the average,
median and 95th-percentile time of a single lookup. Also looks up any URLs given
on the command line.

Setup (once):
    pip install happybase                         # in the client container
    hbase-daemon.sh start thrift                  # in the HBase master container (port 9090)

    python3 hbase/lookup_demo.py --host hbase-master -n 1000
    python3 hbase/lookup_demo.py --host hbase-master 'http://example.com/login'
"""
import argparse
import hashlib
import re
import statistics
import time

import happybase


def clean_url(url):
    """Normalises a URL exactly like data/clean.py, so its MD5 matches the row key:
    no scheme, lowercase user@host:port without "www.", a trailing dot or the default
    ports 80/443, and no path that is only "/"."""
    rest = re.sub(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://", "", url.strip())
    auth = re.match(r"^[^/?#]*", rest).group(0)
    tail = rest[len(auth):]
    auth = re.sub(r":(80|443)$", "", re.sub(r"\.$", "", re.sub(r"^www\.", "", auth.lower())))
    return auth + ("" if tail == "/" else tail)


def show(table, key):
    t0 = time.perf_counter()
    row = table.row(key)
    ms = (time.perf_counter() - t0) * 1000
    values = {k.decode().split(":", 1)[1]: v.decode() for k, v in row.items()}
    return ms, values


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("urls", nargs="*", help="URLs to look up")
    parser.add_argument("--host", default="hbase-master", help="where the Thrift server runs")
    parser.add_argument("--port", type=int, default=9090)
    parser.add_argument("-n", type=int, default=1000, help="number of lookups for the timing test")
    args = parser.parse_args()

    conn = happybase.Connection(args.host, port=args.port)
    urls = conn.table("url_risk")

    for url in args.urls:
        key = hashlib.md5(clean_url(url).encode("utf-8")).hexdigest().encode()
        ms, values = show(urls, key)
        print(f"{url}\n   {values or 'not found'}   ({ms:.2f} ms)")

    if args.n > 0:
        keys = [k for k, _ in urls.scan(limit=args.n, columns=[b"d:score"])]
        times = [show(urls, k)[0] for k in keys]
        times.sort()
        print(f"\n{len(times)} single-row lookups on url_risk:")
        print(f"   average {statistics.mean(times):.2f} ms, median {statistics.median(times):.2f} ms, "
              f"95th percentile {times[int(len(times) * 0.95) - 1]:.2f} ms")
    conn.close()


if __name__ == "__main__":
    main()
