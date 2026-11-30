//! Unix process-crash coverage. Windows positional writes and power-loss behavior are untested.

#![cfg(unix)]
#![forbid(unsafe_code)]

use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, Bitfield, PieceIndex};
use nt_storage::{FilePool, FileStorage, LayoutFile, Storage, StorageLayout};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const CHILD_DIR: &str = "NT_STORAGE_CRASH_TEST_DIR";
const SIZE_LIMIT: &str = "NT_STORAGE_CRASH_TEST_SIZE_LIMIT";
const STOP_AT_EVENT: &str = "NT_STORAGE_CRASH_TEST_STOP_AT_EVENT";
const PIECE_LEN: u32 = 16 * BLOCK_SIZE;
const PIECES: u32 = 8;
const MIDDLE_LEN: u64 = (2 * PIECE_LEN + PIECE_LEN / 2 + BLOCK_SIZE) as u64;
const CHECKPOINT: &str = "have.checkpoint";
const HALF_WRITTEN: u8 = b'W';
const FLUSH_STARTED: u8 = b'F';
const FLUSH_RETURNED: u8 = b'D';
const CHECKPOINT_RETURNED: u8 = b'C';
const STAGES: [u8; 4] = [
    HALF_WRITTEN,
    FLUSH_STARTED,
    FLUSH_RETURNED,
    CHECKPOINT_RETURNED,
];

fn storage(root: &Path) -> Result<FileStorage, nt_storage::LayoutError> {
    let piece_len = u64::from(PIECE_LEN);
    let files = [
        ("first", piece_len),
        ("middle", MIDDLE_LEN),
        ("last", u64::from(PIECES - 1) * piece_len - MIDDLE_LEN),
    ]
    .into_iter()
    .map(|(name, length)| LayoutFile {
        path: name.into(),
        length,
        pad: false,
    })
    .collect();
    let layout = StorageLayout::new(files, PIECE_LEN)?;
    // A piece crosses a file boundary. A one-handle pool also exercises syncing evicted files.
    Ok(FileStorage::new(
        root.join("payload"),
        layout,
        Arc::new(FilePool::new(1)),
    ))
}

fn payload(piece: u32) -> Bytes {
    let mut bytes = vec![0; PIECE_LEN as usize];
    let (blocks, _) = bytes.as_chunks_mut::<{ BLOCK_SIZE as usize }>();
    for (block, chunk) in blocks.iter_mut().enumerate() {
        chunk.fill((piece as usize * (PIECE_LEN / BLOCK_SIZE) as usize + block + 1) as u8);
    }
    bytes.into()
}

fn save_checkpoint(root: &Path, have: &Bitfield) -> TestResult {
    // Model the session's persisted have-bitfield. The storage crate has no dependency on
    // nt-resume. That crate's crash_consistency test exercises its actual record and store.
    let mut stage = tempfile::NamedTempFile::new_in(root)?;
    stage.write_all(have.as_bytes())?;
    stage.as_file().sync_all()?;
    stage.persist(root.join(CHECKPOINT))?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn load_checkpoint(root: &Path) -> Result<Bitfield, io::Error> {
    Bitfield::from_bytes(&fs::read(root.join(CHECKPOINT))?, PIECES)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid checkpoint bitfield"))
}

fn seed_checkpoint(root: &Path) -> Result<Bitfield, Box<dyn std::error::Error>> {
    let st = storage(root)?;
    st.write(PieceIndex(0), 0, &[payload(0)])?;
    st.flush()?;
    let mut have = Bitfield::new(PIECES);
    have.set(0);
    save_checkpoint(root, &have)?;
    Ok(have)
}

fn child_command(root: &Path, size_limit: bool) -> io::Result<Command> {
    let exe = env::current_exe()?;
    let mut command = if size_limit {
        // Ignore SIGXFSZ across exec so the limit is returned as EFBIG from pwrite(2).
        let mut shell = Command::new("/bin/sh");
        shell.args(["-c", "trap '' XFSZ && ulimit -f 8 && exec \"$@\"", "sh"]);
        shell.arg(exe).env(SIZE_LIMIT, "1");
        shell
    } else {
        let mut command = Command::new(exe);
        command.env_remove(SIZE_LIMIT);
        command
    };
    command
        .args(["--exact", "crash_writer", "--nocapture"])
        .env(CHILD_DIR, root);
    Ok(command)
}

#[test]
fn crash_writer() -> TestResult {
    let Some(root) = env::var_os(CHILD_DIR) else {
        return Ok(());
    };
    let root = Path::new(&root);
    let st = storage(root)?;
    if env::var_os(SIZE_LIMIT).is_some() {
        let error = st
            .write(PieceIndex(1), 0, &[payload(1)])
            .expect_err("file size limit must fail");
        assert_eq!(error.kind(), io::ErrorKind::FileTooLarge, "{error}");
        return Ok(());
    }

    let mut have = load_checkpoint(root)?;
    let mut progress = File::options().append(true).open(root.join("progress"))?;
    let stop_at = env::var(STOP_AT_EVENT)?.parse::<u64>()?;
    let mut event = 0;
    let mut record = |stage| -> TestResult {
        progress.write_all(&[stage])?;
        event += 1;
        if event == stop_at {
            // The parent keeps stdin open until it kills us. EOF also lets a failed
            // parent release the writer without it doing further writes.
            assert_eq!(
                io::stdin().read(&mut [0])?,
                0,
                "unexpected input from parent"
            );
            return Err(
                io::Error::new(io::ErrorKind::BrokenPipe, "crash parent closed stdin").into(),
            );
        }
        Ok(())
    };
    for piece in 1..PIECES {
        let bytes = payload(piece);
        let half = PIECE_LEN / 2;
        st.write(PieceIndex(piece), 0, &[bytes.slice(..half as usize)])?;
        record(HALF_WRITTEN)?;
        st.write(PieceIndex(piece), half, &[bytes.slice(half as usize..)])?;
        record(FLUSH_STARTED)?;
        st.flush()?;
        record(FLUSH_RETURNED)?;
        have.set(piece);
        save_checkpoint(root, &have)?;
        record(CHECKPOINT_RETURNED)?;
    }

    Err(format!("crash stop event {stop_at} was never reached").into())
}

struct CrashChild(Child);

impl CrashChild {
    fn wait_for_progress(&mut self, progress: &Path, target: u64) -> TestResult {
        let deadline = Instant::now() + Duration::from_secs(120);
        while fs::metadata(progress)?.len() < target {
            if let Some(status) = self.0.try_wait()? {
                return Err(
                    format!("storage writer exited before event {target}: {status}").into(),
                );
            }
            if Instant::now() >= deadline {
                return Err(format!("timed out waiting for storage event {target}").into());
            }
            thread::sleep(Duration::from_micros(50));
        }
        Ok(())
    }

    fn kill(mut self) -> TestResult {
        self.0.kill()?;
        assert_eq!(self.0.wait()?.signal(), Some(9), "expected SIGKILL");
        Ok(())
    }
}

impl Drop for CrashChild {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(Some(_))) {
            return;
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn crash_trials(iterations: u32, seed: u64) -> TestResult {
    let start = Instant::now();
    let mut state = seed;
    let mut partial_kills = 0;
    let mut flush_kills = 0;
    let mut flushed_without_checkpoint = 0;
    for iteration in 0..iterations {
        let root = tempfile::tempdir()?;
        let root = root.path();
        seed_checkpoint(root)?;
        let progress = root.join("progress");
        File::create(&progress)?;

        // A fixed LCG makes the chosen pieces reproducible without new deps.
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let piece = 1 + (state >> 32) % 3;
        let target = (piece - 1) * STAGES.len() as u64 + 1 + u64::from(iteration % 3);
        // Freeze the partial and flushed-but-uncheckpointed cases exactly at their
        // boundaries. In the flush case, race the flush and checkpoint as before, but
        // stop the child from running into the next piece while the parent is scheduled out.
        let stop_at = if iteration % 3 == 1 {
            target + 2
        } else {
            target
        };
        let mut child = CrashChild(
            child_command(root, false)?
                .env(STOP_AT_EVENT, stop_at.to_string())
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()?,
        );
        child.wait_for_progress(&progress, target)?;
        child.kill()?;

        let context = format!("seed {seed:#x}, iteration {iteration}, event {target}");
        let events = fs::read(&progress)?;
        assert!(
            (target..=stop_at).contains(&(events.len() as u64))
                && events
                    .iter()
                    .zip(STAGES.iter().cycle())
                    .all(|(a, b)| a == b),
            "{context}: unexpected writer progress {events:?}",
        );
        let checkpointed = 1 + events
            .iter()
            .filter(|&&event| event == CHECKPOINT_RETURNED)
            .count() as u32;
        let flushed = 1 + events
            .iter()
            .filter(|&&event| event == FLUSH_RETURNED)
            .count() as u32;
        let have = load_checkpoint(root).map_err(|error| format!("{context}: {error}"))?;
        let claimed = have.count_ones();
        // The atomic rename can become visible before acknowledgment. Publishing a bit
        // always requires a successful flush, whose acknowledgment precedes the rename.
        assert!(
            (checkpointed..=flushed).contains(&claimed),
            "{context}: checkpointed {checkpointed}, flushed {flushed}, claimed {claimed}"
        );
        assert!(
            have.iter_ones().eq(0..claimed),
            "{context}: have bits must be a prefix"
        );

        let reopened = storage(root)?;
        for piece in 0..flushed {
            let actual = reopened
                .read_piece(PieceIndex(piece))
                .map_err(|error| format!("{context}: missing flushed piece {piece}: {error}"))?;
            assert!(
                actual == payload(piece),
                "{context}: incorrect bytes in flushed piece {piece}"
            );
        }
        partial_kills += u32::from(events.last() == Some(&HALF_WRITTEN));
        flush_kills += u32::from(events.last() == Some(&FLUSH_STARTED));
        flushed_without_checkpoint += u32::from(flushed > claimed);
    }
    eprintln!(
        "storage: {iterations} SIGKILLs, seed {seed:#x}, {partial_kills} between piece writes, \
         {flush_kills} before flush acknowledgment, {flushed_without_checkpoint} with flushed but \
         unclaimed pieces, {:?}",
        start.elapsed(),
    );
    Ok(())
}

#[test]
fn flushed_pieces_and_checkpoint_survive_sigkill() -> TestResult {
    crash_trials(24, 0xd029_6e04_9850_f747)
}

#[test]
#[ignore = "extended SIGKILL run"]
fn flushed_pieces_and_checkpoint_survive_sigkill_stress() -> TestResult {
    crash_trials(240, 0x0e6d_a450_db6a_909c)
}

#[test]
fn failed_positional_write_leaves_piece_unclaimed() -> TestResult {
    let root = tempfile::tempdir()?;
    let root = root.path();
    let mut have = seed_checkpoint(root)?;
    // Size the file before installing the limit so FileStorage reaches pwrite instead of
    // failing the sparse extension. EFBIG after a short write is our unprivileged ENOSPC proxy.
    File::create(root.join("payload/middle"))?.set_len(MIDDLE_LEN)?;
    let output = child_command(root, true)?.output()?;
    assert!(
        output.status.success(),
        "size-limited storage writer exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );

    let reopened = storage(root)?;
    assert_eq!(load_checkpoint(root)?, have);
    assert!(reopened.read_piece(PieceIndex(0))? == payload(0));
    let partial = reopened.read_piece(PieceIndex(1))?;
    let expected = payload(1);
    assert_eq!(
        partial.first(),
        expected.first(),
        "expected some bytes to be written"
    );
    assert_eq!(
        partial.last(),
        Some(&0),
        "expected the write to stop at the limit"
    );

    reopened.write(PieceIndex(1), 0, std::slice::from_ref(&expected))?;
    reopened.flush()?;
    have.set(1);
    save_checkpoint(root, &have)?;
    assert_eq!(load_checkpoint(root)?, have);
    assert!(storage(root)?.read_piece(PieceIndex(1))? == expected);
    Ok(())
}
