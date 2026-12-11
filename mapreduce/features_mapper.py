#!/usr/bin/env python3
"""MapReduce feature extraction (Basam), run with Hadoop Streaming.

Computes the length and count features (same definitions as the Spark job in
features/spark_features.py) so we can compare Spark and MapReduce.

Input lines:   url <TAB> label
Output lines:  url <TAB> label <TAB> url_length <TAB> host_length <TAB> ... (see COLUMNS)

It is a map-only job (no reducer needed), every URL is handled on its own.
Test it without Hadoop:
    printf 'http://a.b.com/x?y=1\t1\n' | python3 mapreduce/features_mapper.py
"""
import re
import sys

COLUMNS = ["url_length", "host_length", "path_length", "query_length",
           "num_dots", "num_hyphens", "num_digits", "num_at", "num_question",
           "num_equals", "num_percent", "num_double_slash", "num_subdomains", "num_params"]

SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://")


def features(url):
    rest = SCHEME.sub("", url, count=1)                    # URL without "http://"
    authority = re.match(r"^([^/?#]*)", rest).group(1)     # user@host:port
    hostport = re.sub(r"^.*@", "", authority)              # host:port
    host = re.sub(r":[0-9]*$", "", hostport).lower()       # host
    path = re.match(r"^[^/?#]*([^?#]*)", rest).group(1)
    q = re.search(r"\?([^#]*)", url)
    query = q.group(1) if q else ""

    return [
        len(url),
        len(host),
        len(path),
        len(query),
        url.count("."),
        url.count("-"),
        len(re.findall(r"[0-9]", url)),
        url.count("@"),
        url.count("?"),
        url.count("="),
        url.count("%"),
        rest.count("//"),
        max(host.count(".") - 1, 0),
        query.count("&") + 1 if query else 0,
    ]


def main():
    # read as UTF-8 and don't crash on strange bytes
    sys.stdin.reconfigure(encoding="utf-8", errors="replace")
    sys.stdout.reconfigure(encoding="utf-8")
    for line in sys.stdin:
        parts = line.rstrip("\n").split("\t")
        if len(parts) < 2 or parts[0] == "":
            continue                     # skip broken lines
        url, label = parts[0], parts[1]
        values = features(url)
        print(url + "\t" + label + "\t" + "\t".join(str(v) for v in values))


if __name__ == "__main__":
    main()
