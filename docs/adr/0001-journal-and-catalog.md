# 0001 Durable ingestion and publication

Use SQLite WAL with `synchronous=FULL` for the operational database. One
ingest transaction stores normalized record payloads, received timestamps,
and optional delivery identities. A pressure failure rolls back the batch.
Return OTLP success or partial success only after that transaction commits.

Partition historical files by a validated app ID, category and UTC date.
Seal against explicit journal sequences. Persist intent, write a temporary
Parquet file in the destination filesystem, validate and fsync it, then
rename and fsync the parent directory where supported. Publish the catalog
entry and seal the sequences atomically in SQLite before reclaiming the
journal. Recovery uses persisted intents and catalog state to reconcile
files after an interruption. File existence alone cannot commit a seal.

Readers pin a catalog generation under an expiring lease. Compaction
publishes the replacement and retires the old entries in one transaction.
Reclaim retired files after relevant leases expire.
