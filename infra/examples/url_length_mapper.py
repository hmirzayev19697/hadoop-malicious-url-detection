#!/usr/bin/env python3
"""Hadoop Streaming example mapper: reads one URL per line, emits "label<TAB>length".

Used by the smoke test to prove MapReduce with Python works. Basam's real
feature job follows the same pattern (read lines from stdin, print to stdout).
"""
import sys

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) < 2:
        continue
    url, label = parts[0], parts[1]
    print(f"{label}\t{len(url)}")
