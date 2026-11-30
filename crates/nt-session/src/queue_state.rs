//! The queue manager's persisted per-torrent state (`<state_dir>/queue.state`): queue
//! position, the auto-managed flag and the seeding goals. One small text file for the whole
//! session, because positions only mean something relative to each other and the goals and
//! seeded time are not part of a torrent's resume record.
//!
//! Format: a header line `nt-queue 1`, then one line per torrent, space separated:
//! `<info hash hex> <position|-> <auto_managed 0|1> <ratio|-|inf> <seed secs|-> <seeded secs> <flags>`.
//! `flags` bit 0: paused by a reached goal, bit 1: the goal was waived by a user resume.
//! Unreadable lines are skipped; the file is replaced atomically.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nt_core::Id20;

const FILE: &str = "queue.state";
const HEADER: &str = "nt-queue 1";
/// Entries kept at most (a corrupt or hostile file cannot make the session allocate more).
const MAX_ENTRIES: usize = 100_000;
const MAX_BYTES: u64 = 16 * 1024 * 1024;

/// What is remembered about one torrent.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Saved {
    /// Index in the download queue when last written.
    pub(crate) position: Option<u32>,
    pub(crate) auto_managed: bool,
    /// The torrent's own share ratio goal (`None`: the session's; infinity: none at all).
    pub(crate) ratio: Option<f64>,
    /// The torrent's own seed time goal (`None`: the session's).
    pub(crate) seed_time: Option<Duration>,
    /// Time spent seeding while active, over all runs.
    pub(crate) seeded: Duration,
    /// Paused by a reached goal and not resumed since.
    pub(crate) goal_paused: bool,
    /// A user resume overrode the reached goal; cleared when a goal is changed.
    pub(crate) goal_waived: bool,
}

impl Default for Saved {
    fn default() -> Self {
        Self {
            position: None,
            auto_managed: true,
            ratio: None,
            seed_time: None,
            seeded: Duration::ZERO,
            goal_paused: false,
            goal_waived: false,
        }
    }
}

pub(crate) fn encode(entries: &HashMap<Id20, Saved>) -> String {
    let mut rows: Vec<(&Id20, &Saved)> = entries.iter().collect();
    rows.sort_by_key(|(ih, s)| (s.position.unwrap_or(u32::MAX), **ih));
    let mut out = String::with_capacity(64 + rows.len() * 90);
    out.push_str(HEADER);
    out.push('\n');
    for (ih, s) in rows {
        let _ = write!(out, "{ih} ");
        match s.position {
            Some(p) => {
                let _ = write!(out, "{p} ");
            }
            None => out.push_str("- "),
        }
        let _ = write!(out, "{} ", u8::from(s.auto_managed));
        match s.ratio {
            Some(r) => {
                let _ = write!(out, "{r} ");
            }
            None => out.push_str("- "),
        }
        match s.seed_time {
            Some(t) => {
                let _ = write!(out, "{} ", t.as_secs());
            }
            None => out.push_str("- "),
        }
        let flags = u8::from(s.goal_paused) | (u8::from(s.goal_waived) << 1);
        let _ = writeln!(out, "{} {flags}", s.seeded.as_secs());
    }
    out
}

fn parse_line(line: &str) -> Option<(Id20, Saved)> {
    let mut f = line.split(' ');
    let ih = Id20::from_str(f.next()?).ok()?;
    let position = match f.next()? {
        "-" => None,
        p => Some(p.parse().ok()?),
    };
    let auto_managed = match f.next()? {
        "0" => false,
        "1" => true,
        _ => return None,
    };
    let ratio = match f.next()? {
        "-" => None,
        r => {
            let r: f64 = r.parse().ok()?;
            if r.is_nan() || r < 0.0 {
                return None;
            }
            Some(r)
        }
    };
    let seed_time = match f.next()? {
        "-" => None,
        t => Some(Duration::from_secs(t.parse().ok()?)),
    };
    let seeded = Duration::from_secs(f.next()?.parse().ok()?);
    let flags: u8 = f.next()?.parse().ok()?;
    if f.next().is_some() {
        return None;
    }
    Some((
        ih,
        Saved {
            position,
            auto_managed,
            ratio,
            seed_time,
            seeded,
            goal_paused: flags & 1 != 0,
            goal_waived: flags & 2 != 0,
        },
    ))
}

pub(crate) fn decode(text: &str) -> HashMap<Id20, Saved> {
    let mut lines = text.lines();
    if lines.next() != Some(HEADER) {
        return HashMap::new();
    }
    lines.take(MAX_ENTRIES).filter_map(parse_line).collect()
}

/// Loads the file; a missing, unreadable or foreign one is an empty state. Blocking.
pub(crate) fn load(dir: &Path) -> HashMap<Id20, Saved> {
    sweep_stale(dir, STALE_TMP);
    let Ok(file) = File::open(dir.join(FILE)) else {
        return HashMap::new();
    };
    let mut text = String::new();
    if file.take(MAX_BYTES).read_to_string(&mut text).is_err() {
        tracing::warn!("ignoring the unreadable queue state");
        return HashMap::new();
    }
    decode(&text)
}

/// Staging files older than this are leftovers of a crashed write.
const STALE_TMP: Duration = Duration::from_secs(3600);

/// Removes `queue.state.<pid>.<counter>.tmp` files whose mtime is older than `max_age`
/// (never a fresh one: another process may be mid-write). Best effort. Blocking.
pub(crate) fn sweep_stale(dir: &Path, max_age: Duration) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    for e in rd.flatten() {
        let Some(name) = e.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !crate::resume::is_unique_tmp(&name, FILE) {
            continue;
        }
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > max_age);
        if old {
            let _ = fs::remove_file(e.path());
        }
    }
}

/// Replaces the file atomically (temporary file, sync, rename). Blocking.
pub(crate) fn save(dir: &Path, text: &str) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let path = dir.join(FILE);
    // Unique per call (process id + counter): two writers on one state dir (a session that
    // was just shut down and its successor, say) never share a staging file.
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let temp = dir.join(format!(
        "{FILE}.{}.{}.tmp",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let result = (|| {
        let mut f = File::create(&temp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        drop(f);
        fs::rename(&temp, &path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ih(n: u8) -> Id20 {
        Id20([n; 20])
    }

    #[test]
    fn round_trips_every_field() {
        let mut m = HashMap::new();
        m.insert(
            ih(1),
            Saved {
                position: Some(3),
                auto_managed: false,
                ratio: Some(1.5),
                seed_time: Some(Duration::from_secs(90)),
                seeded: Duration::from_secs(12),
                goal_paused: true,
                goal_waived: true,
            },
        );
        m.insert(
            ih(2),
            Saved {
                ratio: Some(f64::INFINITY),
                ..Saved::default()
            },
        );
        m.insert(ih(3), Saved::default());
        assert_eq!(decode(&encode(&m)), m);
    }

    #[test]
    fn concurrent_saves_on_one_dir_never_fail_and_leave_a_valid_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = HashMap::new();
        m.insert(ih(1), Saved::default());
        let text = encode(&m);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..200 {
                        save(dir.path(), &text).unwrap();
                    }
                });
            }
        });
        assert_eq!(load(dir.path()), m);
        let names: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, [std::ffi::OsString::from(FILE)]);
    }

    #[test]
    fn sweep_removes_only_old_matching_staging_files() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("queue.state.1.2.tmp");
        let other = dir.path().join("queue.state.x.tmp");
        fs::write(&tmp, b"x").unwrap();
        fs::write(&other, b"x").unwrap();
        sweep_stale(dir.path(), Duration::from_secs(3600));
        assert!(tmp.exists(), "a fresh staging file is left alone");
        sweep_stale(dir.path(), Duration::ZERO);
        assert!(!tmp.exists());
        assert!(other.exists());
    }

    #[test]
    fn junk_is_skipped_and_a_foreign_header_is_empty() {
        assert!(decode("hello\n").is_empty());
        let good = format!("{} 0 1 - - 0 0", ih(7));
        let text = format!(
            "{HEADER}\nnonsense\n{good}\n{} x 1 - - 0 0\n{good} extra\n",
            ih(8)
        );
        let m = decode(&text);
        assert_eq!(m.len(), 1);
        assert_eq!(m[&ih(7)].position, Some(0));
        assert!(decode(&format!("{HEADER}\n{} 0 1 NaN - 0 0\n", ih(9))).is_empty());
        assert!(decode(&format!("{HEADER}\n{} 0 1 -1 - 0 0\n", ih(9))).is_empty());
    }
}
