# Benchmark: matching words

pgvector, and SQLite when a query has an embedding, match words in Python
(`build_lexical_candidates` in `ncp/stores/retrieval.py`) over all chunks that a query may
see. This is a baseline of what that costs, for later changes to compare with.

```bash
python -m benchmarks.retrieval.lexical_speed                  # about a minute
python -m benchmarks.retrieval.lexical_speed --chunks 10000   # about as long again
```

Median / p95 in milliseconds of 20 runs after 2 to warm up, one at a time, with chunks of 80
words from a fixed seed. Python 3.12.3, Linux x86_64, 4 virtual CPUs. "Before" is the
matcher of 1.9.7, which split text at spaces only.

| Chunks | Text | Query | Now | Before |
|---|---|---|---|---|
| 1,000 | ASCII | plain words | 44 / 47 | 25 / 26 |
| 1,000 | ASCII | multiword identifiers | 55 / 59 | 24 / 28 |
| 1,000 | with accents | plain words | 61 / 64 | 31 / 32 |
| 1,000 | with accents | multiword identifiers | 68 / 70 | 28 / 31 |
| 2,500 | ASCII | plain words | 114 / 115 | 64 / 66 |
| 2,500 | ASCII | multiword identifiers | 146 / 156 | 69 / 74 |
| 2,500 | with accents | plain words | 158 / 182 | 83 / 89 |
| 2,500 | with accents | multiword identifiers | 177 / 190 | 80 / 91 |
| 5,000 | ASCII | plain words | 239 / 264 | 140 / 166 |
| 5,000 | ASCII | multiword identifiers | 284 / 340 | 134 / 148 |
| 5,000 | with accents | plain words | 339 / 366 | 186 / 206 |
| 5,000 | with accents | multiword identifiers | 389 / 418 | 158 / 172 |
| 10,000 | ASCII | plain words | 469 / 511 | 268 / 299 |
| 10,000 | ASCII | multiword identifiers | 576 / 630 | 259 / 297 |
| 10,000 | with accents | plain words | 603 / 652 | 333 / 382 |
| 10,000 | with accents | multiword identifiers | 710 / 764 | 316 / 378 |

- Time grows with the number of chunks. The new matcher takes about 1.7 to 2.5 times as long:
  it reads words instead of splitting at spaces, and looks for the phrases of an identifier.
- No other work of a query is in here: not the database, not the scoring by trust and age.
- No test checks these times, because they depend on the machine.
