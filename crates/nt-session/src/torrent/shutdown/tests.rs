use super::*;
use std::io::Write;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn startup_summary_accounts_for_delayed_completion_consumption() {
    let mut progress = Progress::new();
    let completed = Instant::now() - Duration::from_secs(30);
    // The worker has completed; the actor has not consumed its reply for 30s.
    Arc::get_mut(&mut progress).unwrap().started = completed;
    {
        let mut timings = progress.timings.lock().unwrap();
        timings.phase = Phase::Done;
        timings.since = completed;
    }
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        progress.report_startup(Id20::default(), "finished");
    });
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(
        text.contains("slow or incomplete startup checkpoint"),
        "{text}"
    );
    assert!(text.contains("phase=\"done\""), "{text}");
    let number = |name| -> u64 {
        text.split_whitespace()
            .find_map(|field| field.strip_prefix(&format!("{name}=")))
            .unwrap_or_else(|| panic!("missing {name}: {text}"))
            .parse()
            .unwrap()
    };
    assert!(number("done_ms") >= 30_000, "{text}");
    let accounted: u64 = [
        "capacity_ms",
        "queue_ms",
        "flush_ms",
        "inspect_ms",
        "record_ms",
        "done_ms",
    ]
    .into_iter()
    .map(number)
    .sum();
    assert!(number("elapsed_ms").abs_diff(accounted) <= 1, "{text}");
}
