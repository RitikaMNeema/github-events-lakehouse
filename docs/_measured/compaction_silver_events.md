# Compaction: `silver.events`

Measured 2026-11-28 20:19 UTC, target file size 128 MB.

| Metric | Before | After |
|---|---|---|
| Data files | 24 | 24 |
| Avg file size | 4.3 MB | 4.3 MB |
| Smallest file | 3.2 MB | 3.2 MB |
| Largest file | 5.6 MB | 5.6 MB |
| Total size | 102.7 MB | 102.7 MB |
| Records | 3,828,108 | 3,828,108 |

Record count must be identical before and after. Compaction rewrites file layout only; if this number moves, the job has a bug.
