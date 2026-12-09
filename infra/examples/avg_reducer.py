#!/usr/bin/env python3
"""Hadoop Streaming example reducer: average value per key (input is sorted by key)."""
import sys

current, total, count = None, 0, 0
for line in sys.stdin:
    key, value = line.rstrip("\n").split("\t")
    if key != current and current is not None:
        print(f"{current}\t{total / count:.2f}")
        total, count = 0, 0
    current = key
    total += int(value)
    count += 1
if current is not None:
    print(f"{current}\t{total / count:.2f}")
