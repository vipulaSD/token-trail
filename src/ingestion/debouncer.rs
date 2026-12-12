use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

/// Starvation-free leading-deadline debouncer that deduplicates filesystem
/// paths into bounded batches.
pub(crate) async fn run_debouncer(
    mut rx_raw: mpsc::Receiver<PathBuf>,
    tx_batches: mpsc::Sender<Vec<PathBuf>>,
    debounce_window: Duration,
    max_batch_size: usize,
) {
    let max_batch_size = max_batch_size.max(1);
    let mut pending: HashSet<PathBuf> = HashSet::new();
    let mut deadline: Option<Instant> = None;

    loop {
        if pending.is_empty() {
            let Some(path) = rx_raw.recv().await else {
                break;
            };
            pending.insert(path);
            if pending.len() >= max_batch_size {
                if !flush(&mut pending, &tx_batches).await {
                    break;
                }
            } else {
                deadline = Some(Instant::now() + debounce_window);
            }
            continue;
        }

        let Some(target_deadline) = deadline else {
            if !flush(&mut pending, &tx_batches).await {
                break;
            }
            continue;
        };

        tokio::select! {
            maybe_path = rx_raw.recv() => {
                if let Some(path) = maybe_path {
                    pending.insert(path);
                    if pending.len() >= max_batch_size {
                        deadline = None;
                        if !flush(&mut pending, &tx_batches).await {
                            break;
                        }
                    }
                } else {
                    let _ = flush(&mut pending, &tx_batches).await;
                    break;
                }
            }
            () = tokio::time::sleep_until(target_deadline) => {
                deadline = None;
                if !flush(&mut pending, &tx_batches).await {
                    break;
                }
            }
        }
    }
}

async fn flush(pending: &mut HashSet<PathBuf>, tx_batches: &mpsc::Sender<Vec<PathBuf>>) -> bool {
    if pending.is_empty() {
        return true;
    }
    let batch: Vec<PathBuf> = pending.drain().collect();
    tx_batches.send(batch).await.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deduplicates_burst_of_events_into_single_batch() {
        let (tx_raw, rx_raw) = mpsc::channel(16);
        let (tx_batches, mut rx_batches) = mpsc::channel(16);

        let handle = tokio::spawn(run_debouncer(
            rx_raw,
            tx_batches,
            Duration::from_millis(40),
            64,
        ));

        for _ in 0..5 {
            tx_raw.send(PathBuf::from("/tmp/a.jsonl")).await.unwrap();
        }
        tx_raw.send(PathBuf::from("/tmp/b.jsonl")).await.unwrap();

        let mut batch = tokio::time::timeout(Duration::from_secs(1), rx_batches.recv())
            .await
            .expect("batch should arrive")
            .expect("channel should be open");
        batch.sort();

        assert_eq!(
            batch,
            vec![PathBuf::from("/tmp/a.jsonl"), PathBuf::from("/tmp/b.jsonl")]
        );

        drop(tx_raw);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn flushes_without_starvation_under_continuous_events() {
        let (tx_raw, rx_raw) = mpsc::channel(64);
        let (tx_batches, mut rx_batches) = mpsc::channel(16);

        let handle = tokio::spawn(run_debouncer(
            rx_raw,
            tx_batches,
            Duration::from_millis(50),
            100,
        ));

        let producer = tokio::spawn(async move {
            for i in 0..12 {
                tx_raw
                    .send(PathBuf::from(format!("/tmp/file-{i}.jsonl")))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(12)).await;
            }
        });

        let first_batch = tokio::time::timeout(Duration::from_millis(200), rx_batches.recv())
            .await
            .expect("leading deadline must flush even during continuous stream")
            .expect("channel should be open");
        assert_ne!(first_batch, Vec::<PathBuf>::new());
        assert!(first_batch.len() < 12);

        producer.await.unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn flushes_immediately_at_max_batch_size() {
        let (tx_raw, rx_raw) = mpsc::channel(16);
        let (tx_batches, mut rx_batches) = mpsc::channel(16);

        let handle = tokio::spawn(run_debouncer(
            rx_raw,
            tx_batches,
            Duration::from_secs(60),
            2,
        ));

        tx_raw.send(PathBuf::from("/tmp/1.jsonl")).await.unwrap();
        tx_raw.send(PathBuf::from("/tmp/2.jsonl")).await.unwrap();

        let batch = tokio::time::timeout(Duration::from_millis(200), rx_batches.recv())
            .await
            .expect("max_batch_size should flush immediately")
            .expect("channel should be open");
        assert_eq!(batch.len(), 2);

        drop(tx_raw);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn flushes_pending_items_on_channel_close() {
        let (tx_raw, rx_raw) = mpsc::channel(16);
        let (tx_batches, mut rx_batches) = mpsc::channel(16);

        let handle = tokio::spawn(run_debouncer(
            rx_raw,
            tx_batches,
            Duration::from_secs(60),
            64,
        ));

        tx_raw.send(PathBuf::from("/tmp/last.jsonl")).await.unwrap();
        drop(tx_raw);

        let batch = tokio::time::timeout(Duration::from_millis(200), rx_batches.recv())
            .await
            .expect("pending items must flush on close")
            .expect("channel should be open");
        assert_eq!(batch, vec![PathBuf::from("/tmp/last.jsonl")]);

        handle.await.unwrap();
    }
}
