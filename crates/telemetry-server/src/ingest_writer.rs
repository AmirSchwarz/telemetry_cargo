use crate::ingest::IngestApp;
use server_otlp::DecodedRecord;
use server_storage::{AppendBatch, Journal, Record, Signal};
use std::mem::size_of;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::time::{timeout_at, Instant};

const QUEUE_REQUESTS: usize = 128;
const QUEUE_BYTES: usize = 16 * 1024 * 1024;
const GROUP_REQUESTS: usize = 32;
const GROUP_RECORDS: usize = 1024;
const GROUP_BYTES: usize = 2 * 1024 * 1024;
const GROUP_DELAY: Duration = Duration::from_millis(2);

pub struct Writer {
    queue: mpsc::Sender<PendingAppend>,
    bytes: Arc<Semaphore>,
}

struct PendingAppend {
    app: Arc<IngestApp>,
    signal: Signal,
    received_at_unix_ms: i64,
    records: Vec<DecodedRecord>,
    result: oneshot::Sender<bool>,
    byte_slots: OwnedSemaphorePermit,
}

impl Writer {
    pub fn spawn(journal: Arc<Mutex<Journal>>, storage_open: Arc<AtomicBool>) -> Self {
        let (queue, receiver) = mpsc::channel(QUEUE_REQUESTS);
        tokio::spawn(run(journal, storage_open, receiver));
        Self {
            queue,
            bytes: Arc::new(Semaphore::new(QUEUE_BYTES)),
        }
    }

    pub fn has_capacity(&self) -> bool {
        !self.queue.is_closed() && self.queue.capacity() > 0 && self.bytes.available_permits() > 0
    }

    pub fn enqueue(
        &self,
        app: Arc<IngestApp>,
        signal: Signal,
        received_at_unix_ms: i64,
        records: Vec<DecodedRecord>,
    ) -> Option<oneshot::Receiver<bool>> {
        let bytes = records.capacity() * size_of::<DecodedRecord>()
            + records
                .iter()
                .map(|record| {
                    record.payload.capacity()
                        + record.delivery_key.as_ref().map_or(0, Vec::capacity)
                })
                .sum::<usize>();
        let byte_slots = self
            .bytes
            .clone()
            .try_acquire_many_owned(u32::try_from(bytes).ok()?)
            .ok()?;
        let (result, response) = oneshot::channel();
        self.queue
            .try_send(PendingAppend {
                app,
                signal,
                received_at_unix_ms,
                records,
                result,
                byte_slots,
            })
            .ok()?;
        Some(response)
    }
}

async fn run(
    journal: Arc<Mutex<Journal>>,
    storage_open: Arc<AtomicBool>,
    mut queue: mpsc::Receiver<PendingAppend>,
) {
    while let Some(first) = queue.recv().await {
        let mut records = first.records.len();
        let mut bytes = first.byte_slots.num_permits();
        let mut group = vec![first];
        let deadline = Instant::now() + GROUP_DELAY;
        // A busy writer drains available requests immediately, and sparse arrivals
        // can share the next durable commit within a short, fixed window.
        while group.len() < GROUP_REQUESTS && records < GROUP_RECORDS && bytes < GROUP_BYTES {
            let Ok(Some(next)) = timeout_at(deadline, queue.recv()).await else {
                break;
            };
            records += next.records.len();
            bytes += next.byte_slots.num_permits();
            group.push(next);
        }
        let journal = Arc::clone(&journal);
        let storage_open = Arc::clone(&storage_open);
        if tokio::task::spawn_blocking(move || write_group(&journal, &storage_open, group))
            .await
            .is_err()
        {
            eprintln!("telemetry journal writer stopped");
            break;
        }
    }
}

fn write_group(journal: &Mutex<Journal>, storage_open: &AtomicBool, group: Vec<PendingAppend>) {
    let records: Vec<Vec<Record<'_>>> = group
        .iter()
        .map(|request| {
            request
                .records
                .iter()
                .map(|record| Record {
                    payload: &record.payload,
                    delivery_key: record.delivery_key.as_deref(),
                })
                .collect()
        })
        .collect();
    let batches: Vec<_> = group
        .iter()
        .zip(&records)
        .map(|(request, records)| AppendBatch {
            app_id: request.app.id(),
            signal: request.signal,
            received_at_unix_ms: request.received_at_unix_ms,
            records,
        })
        .collect();
    let outcomes = journal.lock().ok().and_then(|mut journal| {
        if storage_open.load(Ordering::Relaxed) {
            journal.append_group(&batches).ok()
        } else {
            None
        }
    });
    for (index, request) in group.into_iter().enumerate() {
        let committed = outcomes
            .as_ref()
            .and_then(|outcomes| outcomes.get(index))
            .is_some_and(Option::is_some);
        let _ = request.result.send(committed);
    }
}
