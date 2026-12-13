"""Samples benign full URLs from the Common Crawl columnar URL index (Ayla).

The index is ~300 Parquet files sorted by host name, so a single file only covers a
narrow alphabetical slice of the web (our first attempt gave 1M URLs that were all
*.blogspot.com). This script instead reads one row group from each of N files spread
evenly over the whole index, over HTTP range requests (one at a time) (only the needed columns, never
the whole 500 MB file), and keeps at most --per-domain URLs per registered domain.

    python3 data/sample_commoncrawl.py --out downloads/commoncrawl --files 120 --per-file 100000

Needs: pip install pyarrow
Writes one CSV per index file (cc_<part>.csv, column: url), so a rerun skips finished files.
"""
import argparse
import gzip
import http.client
import io
import os
import random
import time
import urllib.error
import urllib.request

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.parquet as pq

BASE = "https://data.commoncrawl.org/"
UA = "INFT4836-student-project/1.0"
COLUMNS = ["url", "url_host_registered_domain", "fetch_status", "content_mime_detected"]


def latest_crawl():
    import json
    with urllib.request.urlopen(urllib.request.Request(
            "https://index.commoncrawl.org/collinfo.json", headers={"User-Agent": UA})) as r:
        return json.load(r)[0]["id"]


def index_paths(crawl):
    req = urllib.request.Request(f"{BASE}crawl-data/{crawl}/cc-index-table.paths.gz",
                                 headers={"User-Agent": UA})
    with urllib.request.urlopen(req) as r:
        lines = gzip.GzipFile(fileobj=io.BytesIO(r.read())).read().decode().split()
    return [p for p in lines if "subset=warc" in p]


class RangeFile(io.RawIOBase):
    """A read-only, seekable file over HTTP: every read is one Range request, retried on its
    own when data.commoncrawl.org answers 503 (it rate-limits; parallel requests make it worse)."""

    def __init__(self, url):
        self.url, self.pos = url, 0
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": UA})
        self.size = int(self._retry(lambda: urllib.request.urlopen(req, timeout=60)).headers["Content-Length"])

    @staticmethod
    def _retry(fn, attempts=12):
        for i in range(attempts):
            try:
                return fn()
            except (urllib.error.URLError, http.client.HTTPException, OSError) as e:
                wait = min(10 * 2 ** i, 300)
                print(f"   {str(e)[:60]} - retry in {wait}s", flush=True)
                time.sleep(wait)
        raise RuntimeError("too many failed requests")

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, offset, whence=0):
        self.pos = {0: offset, 1: self.pos + offset, 2: self.size + offset}[whence]
        return self.pos

    def read(self, n=-1):
        end = self.size if n is None or n < 0 else min(self.pos + n, self.size)
        if end <= self.pos:
            return b""
        req = urllib.request.Request(self.url, headers={"User-Agent": UA,
                                     "Range": f"bytes={self.pos}-{end - 1}"})
        data = self._retry(lambda: urllib.request.urlopen(req, timeout=120).read())
        self.pos += len(data)
        return data


def read_group(path):
    """Reads one row group from the middle of the file (only the columns we need)."""
    f = pq.ParquetFile(RangeFile(BASE + path), pre_buffer=False)
    return f.read_row_group(f.metadata.num_row_groups // 2, columns=COLUMNS, use_threads=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="downloads/commoncrawl")
    ap.add_argument("--crawl", default=None, help="e.g. CC-MAIN-2026-47 (default: latest)")
    ap.add_argument("--files", type=int, default=120)
    ap.add_argument("--per-file", type=int, default=100_000)
    ap.add_argument("--per-domain", type=int, default=20)
    args = ap.parse_args()

    crawl = args.crawl or latest_crawl()
    paths = index_paths(crawl)
    step = len(paths) / args.files
    chosen = [paths[int(i * step)] for i in range(args.files)]
    os.makedirs(args.out, exist_ok=True)
    print(f"crawl {crawl}: {len(paths)} index files, sampling {len(chosen)}")

    rng = random.Random(42)
    for n, path in enumerate(chosen, 1):
        part = path.split("/")[-1].split("-")[1]
        target = f"{args.out}/cc_{part}.csv"
        if os.path.exists(target):
            continue
        t = read_group(path)
        t = t.filter(pc.and_(pc.equal(t["fetch_status"], 200),
                             pc.equal(t["content_mime_detected"], "text/html")))
        # at most --per-domain URLs per registered domain, chosen at random
        doms = t["url_host_registered_domain"].to_pylist()
        order = list(range(t.num_rows))
        rng.shuffle(order)
        seen, keep = {}, []
        for i in order:
            d = doms[i]
            if seen.get(d, 0) < args.per_domain:
                seen[d] = seen.get(d, 0) + 1
                keep.append(i)
                if len(keep) >= args.per_file:
                    break
        out = t.take(pa.array(sorted(keep))).select(["url"])
        pcsv.write_csv(out, target + ".tmp")
        os.replace(target + ".tmp", target)
        print(f"[{n}/{len(chosen)}] part {part}: {out.num_rows:,} URLs from {len(seen):,} domains",
              flush=True)
        time.sleep(3)   # be polite to the CC servers


if __name__ == "__main__":
    main()
