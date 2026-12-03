# 0003 Retention and quotas

Apply the global default, then the app override, then the category
override. Base raw-data expiration on received time. Keep occurred time
for time-range analysis so delayed events remain queryable. Fingerprints
and daily summaries follow their own retention clocks.

Count the journal, database, temporary files, Parquet, and compaction
workspace against storage limits. Warn at 80%, allow eviction under the
configured policy from 90%, and throttle or reject near 95% while reserving
recovery capacity. The journal's logical byte and row limits provide
backpressure independently of disk accounting. Keep explicit quotas and
retention rules for exports and backups.


The first retirement policy is a uniform, explicitly configured received-time
cutoff for whole files. The catalog bumps an app retirement revision before
physical reclamation. Manifest readers pin the publication high-water mark
and retirement revision. A stale page returns a conflict. Retired entries
remain downloadable for five minutes after the transaction commits. Physical
cleanup keeps catalog tombstones so publication order and deduplication
references survive deletion. New archives form logical app/category/received-day/signal partitions.
A fixed 15-minute read lease pins the app catalog high-water and revision.
Cleanup skips a retired file if a live lease could still see it.

Compaction claims two compatible files with no older journal work outstanding.
It reserves a fresh publication ID, verifies inputs and replacement bytes,
and commits the replacement, predecessor tombstones and lineage together.
A reserved ID is never reused. Ordinary sealing recovers persisted compaction
before publishing newer archives.
