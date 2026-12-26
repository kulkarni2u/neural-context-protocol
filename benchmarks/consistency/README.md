# Consistency overlay benchmark

```bash
python -m benchmarks.consistency.run --output results.json                  # SQLite, about 45 s
NCP_PGVECTOR_DSN=... NCP_REDIS_URL=... \
python -m benchmarks.consistency.run --backend pgvector --output results.json
```

Synthetic data only. For 100, 1,000 and 10,000 dependencies (10 per contract,
one shared by all contracts, one owner per contract):

- `register`, `validate`: one call, against a store holding all sources.
- `record_change_affecting_all_contracts`: one `ingest` that opens a hold and
  queues a warning for every contract. This is the worst case.
- `notification_lag`: from the start of that `ingest` until each warning is
  handed over, with one sender. It is mostly the time spent queueing behind
  the other warnings.
- `budgeted_backlog`: what is left after each pass of 50 warnings, the default
  maintenance limit.
- `delivery`: the sender dies after every seventh send. `lost` counts warnings
  that never reached a receiver, `duplicates_with_effect` repeats that
  `receive` accepted. Either one makes the exit status 1.

Timings depend on the machine and are not gated. Results of the last run (both backends) are
in [results.json](results.json).
