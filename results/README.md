# Data provenance

- `simulation/` contains the complete 121-configuration grid with 30 runs per
  configuration. All 3,630 runs reached steady state. `runs.csv` contains one
  row per run and `aggregated.csv` contains per-configuration statistics.
  `run-records.tar.gz` contains the original compact offline simulation records,
  campaign specification, and configuration table. The `figures/` directory
  contains the panels used in the paper. All run records retain their original
  content checksums.
- `prototype/` contains 30 prototype runs and 3,000 client observations.
  Broker endpoints and individual client and run identifiers were removed.
  The replica column preserves the link between the two CSV tables.
- `broker-benchmark/` contains the benchmark and retained-message follow-up.
  `broker_outcomes.csv` has 10,000 anonymized rows. Each row links the initial
  connection outcome and operation counts to the subsequent retrieval counts
  for the same broker. Rows are sorted by outcomes and omit endpoint and
  topic identifiers. The joint success count uses the strict criterion of
  more than 90 successful trials out of 100 for both operations at the same
  broker. The follow-up retrieval fraction uses the initially verified
  messages as its denominator.

The released timing profiles preserve the numerical samples and omit broker
identifiers. The original campaign fingerprint in the run records identifies
the archived campaign. A new run with the released profile has its own
fingerprint.
