# Key numbers for the report

- Features + training (4 workers): 272 s at 10% of the data, 401 s at 25%. 2.5x the data took 1.5x the time.
  - features: 10% = 124 s, 25% = 201 s
  - train: 10% = 148 s, 25% = 200 s

- Speed-up with 4 workers vs 1:
  - features: 187 s -> 113 s, speed-up 1.66x (efficiency 41%)
  - train: 177 s -> 157 s, speed-up 1.13x (efficiency 28%)
  - total: 364 s -> 270 s, speed-up 1.35x (efficiency 34%)

- Same 14 features, Spark vs MapReduce:
  - 10%: Spark 63 s, MapReduce 53 s (MapReduce 1.20x faster)

Based on 10 successful scalability runs and 4 Spark vs MapReduce runs; each number is the average of its repeats.
