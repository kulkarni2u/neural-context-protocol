# Paired replay: small PR reviews

```bash
python benchmarks/intelligence/run.py                      # SQLite, about 10 s
NCP_PGVECTOR_DSN=... NCP_REDIS_URL=... \
python benchmarks/intelligence/run.py --backend pgvector
```

Simulated: no model is called, and the pull requests, the notes about them and
which notes a review needs are made up from a seed. "Success" means that every
needed note was in the context. The tokens are NCP's estimate of the context
alone. So this checks the machinery and shows what the budget does to a context; it
is no evidence about real reviews. The verdict is always `exploratory`.

90 ordinary reviews teach the candidate what is used. Then 30 other ones run in
both arms, every second one with the candidate first.

| Backend | Seed | Optional tokens unused | Solved, fixed | Solved, candidate | Saving per success |
|---|---|---|---|---|---|
| SQLite | 1 | 73 % | 18/30 | 18/30 | +0.0 % |
| SQLite | 2 | 74 % | 15/30 | 14/30 | -5.5 % |
| SQLite | 3 | 76 % | 18/30 | 18/30 | +1.5 % |
| pgvector | 1 | 78 % | 20/30 | 20/30 | +0.0 % |
| pgvector | 2 | 78 % | 23/30 | 22/30 | -4.2 % |
| pgvector | 3 | 78 % | 20/30 | 21/30 | +6.6 % |

The fixed budget brings in far more than is used, but what is needed is not
always at the top, so a budget that is safe for 95 % of the contexts is hardly
smaller. The candidate therefore stays off. An earlier version looked only at
the size of the used items, not at what ranks before them: it cut the contexts by
36 to 45 % and lost up to 70 % of the solved reviews.
