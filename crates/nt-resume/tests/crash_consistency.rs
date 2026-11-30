//! Unix process-crash coverage. Windows replacement and power-loss behavior are untested.

#![cfg(unix)]
#![forbid(unsafe_code)]

use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use nt_core::{Bitfield, Id20, InfoHash};
use nt_resume::{ResumeData, ResumeRecord, load_record, write_atomic};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const CHILD_DIR: &str = "NT_RESUME_CRASH_TEST_DIR";
const SIZE_LIMIT: &str = "NT_RESUME_CRASH_TEST_SIZE_LIMIT";
const ID: Id20 = Id20([0x42; 20]);
const HASH: InfoHash = InfoHash::V1(ID);
const WRITES: u8 = 10;
const LARGE_PIECE_COUNT: u32 = 256 * 1024;

fn record(generation: u8, piece_count: u32) -> ResumeRecord {
    let mut have = Bitfield::new(piece_count);
    have.set(u32::from(generation % 8));
    let mut data = ResumeData::new(HASH, "/downloads", have, Vec::new());
    data.stats.downloaded = u64::from(generation);
    data.piece_priorities = vec![generation % 8; piece_count as usize];
    ResumeRecord {
        data,
        ban_metadata: Default::default(),
    }
}

fn child_command(root: &Path, size_limit: bool) -> io::Result<Command> {
    let exe = env::current_exe()?;
    let mut command = if size_limit {
        // Ignore SIGXFSZ across exec so the limit is returned as EFBIG from write(2).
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
    let store = root.join("store");
    if env::var_os(SIZE_LIMIT).is_some() {
        let bytes = record(1, LARGE_PIECE_COUNT).encode()?;
        let error = write_atomic(&store, HASH, &bytes).expect_err("file size limit must fail");
        assert_eq!(error.kind(), io::ErrorKind::FileTooLarge, "{error}");
        return Ok(());
    }

    // Prepare the records before the parent starts timing so checksum computation does
    // not dominate the window in which we can interrupt the real atomic writer.
    let records = (1..=WRITES)
        .map(|generation| fs::read(root.join(format!("record-{generation}"))))
        .collect::<io::Result<Vec<_>>>()?;
    let mut progress = File::options().append(true).open(root.join("progress"))?;
    for bytes in records {
        write_atomic(&store, HASH, &bytes)?;
        progress.write_all(b"+")?;
    }

    // If the burst finishes first, stay alive until SIGKILL or the parent closes stdin.
    assert_eq!(
        io::stdin().read(&mut [0])?,
        0,
        "unexpected input from parent"
    );
    Ok(())
}

struct CrashChild(Child);

impl CrashChild {
    fn wait_for(&mut self, description: &str, ready: impl Fn() -> io::Result<bool>) -> TestResult {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready()? {
            if let Some(status) = self.0.try_wait()? {
                return Err(
                    format!("resume writer exited while awaiting {description}: {status}").into(),
                );
            }
            if Instant::now() >= deadline {
                return Err(format!("timed out waiting for {description}").into());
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
    let root = tempfile::tempdir()?;
    let store = root.path().join("store");
    let progress = root.path().join("progress");
    let name = format!("v1-{ID}.resume");
    let published = store.join(&name);
    let staged = store.join(format!("{name}.tmp"));
    fs::create_dir(&store)?;
    let baseline = record(0, 8);
    let baseline_bytes = baseline.encode()?;
    write_atomic(&store, HASH, &baseline_bytes)?;
    let records: Vec<_> = (0..=WRITES)
        .map(|generation| record(generation, LARGE_PIECE_COUNT))
        .collect();
    for generation in 1..=WRITES {
        fs::write(
            root.path().join(format!("record-{generation}")),
            records[usize::from(generation)].encode()?,
        )?;
    }

    let mut state = seed;
    let mut staged_kills = 0;
    let mut newer_than_acknowledged = 0;
    for iteration in 0..iterations {
        // A fixed LCG makes the chosen targets and delays reproducible without new deps.
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let target = 1 + (state >> 32) % u64::from(WRITES / 2);
        let delay = Duration::from_micros((state >> 48) % 1_200);
        File::create(&progress)?;
        let mut child = CrashChild(
            child_command(root.path(), false)?
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()?,
        );
        child.wait_for("a completed checkpoint", || {
            Ok(fs::metadata(&progress)?.len() >= target)
        })?;
        if iteration % 3 == 0 {
            // Sample the window after rename, when the new record may be visible
            // before write_atomic finishes syncing the directory and returns.
            let inode = fs::metadata(&published)?.ino();
            child.wait_for("a published replacement", || {
                Ok(fs::metadata(&published)?.ino() != inode
                    || fs::metadata(&progress)?.len() == u64::from(WRITES))
            })?;
        }
        thread::sleep(delay);
        child.kill()?;

        let context =
            format!("seed {seed:#x}, iteration {iteration}, target {target}, delay {delay:?}");
        let completed = usize::try_from(fs::metadata(&progress)?.len())?;
        let actual = load_record(&store, HASH)
            .map_err(|error| format!("{context}: published record failed to load: {error}"))?
            .ok_or_else(|| format!("{context}: no published record"))?;
        // A successful write is acknowledged before the next begins. The only later
        // record that can be visible was renamed before the child could acknowledge it.
        let newer = records.get(completed + 1) == Some(&actual);
        assert!(
            records.get(completed) == Some(&actual) || newer,
            "{context}: acknowledged {completed}, recovered generation {}",
            actual.data.stats.downloaded,
        );
        newer_than_acknowledged += u32::from(newer);
        staged_kills += u32::from(staged.try_exists()?);

        // This also checks that SIGKILL released the advisory lock. The stable .lock
        // file itself remains in place so all writers continue to use the same inode.
        write_atomic(&store, HASH, &baseline_bytes)?;
        assert!(
            !staged.try_exists()?,
            "{context}: staging file survived recovery"
        );
        assert_eq!(
            load_record(&store, HASH)?.as_ref(),
            Some(&baseline),
            "{context}"
        );
    }
    eprintln!(
        "resume: {iterations} SIGKILLs, seed {seed:#x}, {staged_kills} staged remnants, \
         {newer_than_acknowledged} published before acknowledgment, {:?}",
        start.elapsed(),
    );
    Ok(())
}

#[test]
fn atomic_checkpoint_survives_sigkill() -> TestResult {
    crash_trials(24, 0x90be_8ce1_a450_6ceb)
}

#[test]
#[ignore = "extended SIGKILL run"]
fn atomic_checkpoint_survives_sigkill_stress() -> TestResult {
    crash_trials(240, 0x5f17_29cf_0670_d57a)
}

#[test]
fn failed_stage_write_preserves_checkpoint() -> TestResult {
    let root = tempfile::tempdir()?;
    let store = root.path().join("store");
    fs::create_dir(&store)?;
    let baseline = record(0, 8);
    write_atomic(&store, HASH, &baseline.encode()?)?;

    // A per-process file size limit simulates a short write followed by an error.
    // It is an unprivileged proxy for a full volume, with EFBIG instead of ENOSPC.
    let output = child_command(root.path(), true)?.output()?;
    assert!(
        output.status.success(),
        "size-limited resume writer exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );
    assert_eq!(load_record(&store, HASH)?, Some(baseline));
    let staged = store.join(format!("v1-{ID}.resume.tmp"));
    assert!(!staged.try_exists()?);

    let retry = record(1, LARGE_PIECE_COUNT);
    write_atomic(&store, HASH, &retry.encode()?)?;
    assert_eq!(load_record(&store, HASH)?, Some(retry));
    Ok(())
}
