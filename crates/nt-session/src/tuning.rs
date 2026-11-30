//! Machine-scaled defaults: thread counts, store buffer and connection budget derived from
//! the available cores, memory and descriptor limit. Linux also applies cgroup v2 limits.
//!
//! [`Tuning::for_machine`] is pure and unit-tested; [`Tuning::detect`] reads the inputs once
//! per process. Explicit settings (config fields, CLI flags) always win over these values.

use std::sync::OnceLock;

use crate::fdlimit;

const MIB: u64 = 1024 * 1024;
/// Smallest and largest tuned tokio worker count. More workers than cores are fine for tokio;
/// the floor stays at 4 on desktops because uTP system cost rises with workers (DECISIONS.md).
pub const MIN_WORKER_THREADS: usize = 4;
/// See [`MIN_WORKER_THREADS`]; `nt-engine` clamps the runtime to 1..=16 as well.
pub const MAX_WORKER_THREADS: usize = 16;
/// Store buffer used when the memory size is unknown, and the tuned minimum.
pub const MIN_STORE_BUFFER_BYTES: usize = 64 * 1024 * 1024;
/// Largest tuned store buffer. A bigger one only filled up behind a slow disk (DECISIONS
/// 2026-11-26): 177 MiB mean occupancy, 559 MB peak RSS and a 14 s shutdown flush.
pub const MAX_STORE_BUFFER_BYTES: usize = 128 * 1024 * 1024;
const MIN_CONNECTIONS: usize = 200;
const MAX_CONNECTIONS: usize = 4000;

/// Defaults scaled to the CPU and memory available to the process and its descriptor limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tuning {
    /// Tokio worker threads: `clamp(cores / 4, 4, 16)` (4 on desktops up to 19 cores).
    pub worker_threads: usize,
    /// Hasher threads: `clamp(cores / 2, 2, 16)`.
    pub hasher_threads: usize,
    /// Disk threads: `clamp(cores / 4, 4, 8)`. The floor is the old fixed default: disk threads wait on I/O, they
    /// are not CPU-bound.
    pub disk_threads: usize,
    /// Store buffer: `clamp(RAM / 128, 64 MiB, 128 MiB)`, 64 MiB if the RAM size is unknown.
    pub store_buffer_bytes: usize,
    /// Peer connections: `max(200, min(0.6 * fd_limit, 500 * max(1, cores / 8), 4000))`; the
    /// descriptor term is left out if the limit is unknown or unlimited.
    pub max_connections: usize,
}

/// The default store buffer for a machine with `ram` bytes of memory:
/// `clamp(ram / 128, MIN_STORE_BUFFER_BYTES, MAX_STORE_BUFFER_BYTES)`. Pure.
#[must_use]
pub fn default_store_buffer(ram: u64) -> usize {
    let bytes = (ram / 128).clamp(MIN_STORE_BUFFER_BYTES as u64, MAX_STORE_BUFFER_BYTES as u64);
    usize::try_from(bytes).unwrap_or(MAX_STORE_BUFFER_BYTES)
}

/// What [`Tuning::detect`] read from the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MachineInfo {
    /// Available parallelism, capped on Linux by inherited cgroup v2 CPU quotas rounded up.
    pub cores: usize,
    /// Memory in bytes, if known. Linux takes the minimum of physical RAM and all visible
    /// cgroup v2 `memory.max` and `memory.high` values.
    pub ram_bytes: Option<u64>,
    /// Hard descriptor limit (what the session can raise the soft limit to; read without
    /// changing anything), `None` if unlimited or unknown.
    pub fd_limit: Option<u64>,
}

impl Tuning {
    /// Computes the defaults for a machine. Pure.
    #[must_use]
    pub fn for_machine(cores: usize, ram_bytes: Option<u64>, fd_limit: Option<u64>) -> Self {
        let cores = cores.max(1);
        let store = ram_bytes.map_or(MIN_STORE_BUFFER_BYTES, default_store_buffer);
        let by_cores = 500 * (cores / 8).max(1);
        let mut conns = by_cores.min(MAX_CONNECTIONS);
        if let Some(fd) = fd_limit {
            let by_fd = usize::try_from(fd.saturating_mul(6) / 10).unwrap_or(usize::MAX);
            conns = conns.min(by_fd);
        }
        Self {
            worker_threads: (cores / 4).clamp(MIN_WORKER_THREADS, MAX_WORKER_THREADS),
            hasher_threads: (cores / 2).clamp(2, 16),
            disk_threads: (cores / 4).clamp(4, 8),
            store_buffer_bytes: store,
            max_connections: conns.max(MIN_CONNECTIONS),
        }
    }

    /// Reads the machine once per process (cached) and computes its tuning. Changes nothing
    /// process-wide: the descriptor limit is only read. [`crate::Session::new`] raises it and
    /// lowers `max_connections` to what actually fits.
    #[must_use]
    pub fn detect() -> Self {
        let m = Self::machine();
        Self::for_machine(m.cores, m.ram_bytes, m.fd_limit)
    }

    /// The inputs [`Tuning::detect`] uses (cached).
    #[must_use]
    pub fn machine() -> MachineInfo {
        static INFO: OnceLock<MachineInfo> = OnceLock::new();
        *INFO.get_or_init(|| {
            let machine = MachineInfo {
                cores: std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
                ram_bytes: os_total_ram().filter(|r| *r >= MIB),
                fd_limit: fdlimit::hard(),
            };
            #[cfg(target_os = "linux")]
            let machine = cgroup::constrain(
                machine,
                |path| std::fs::read_to_string(path).ok(),
                std::path::Path::is_dir,
            );
            MachineInfo {
                ram_bytes: machine.ram_bytes.filter(|r| *r >= MIB),
                ..machine
            }
        })
    }
}

#[cfg(target_os = "linux")]
fn os_total_ram() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    parse_meminfo(&s)
}

#[cfg(target_os = "macos")]
fn os_total_ram() -> Option<u64> {
    // A subprocess is the only dependency-free way (`unsafe` is forbidden). It runs on a
    // helper thread so a missing, slow or hung `sysctl` costs at most the timeout; the
    // result is cached for the process by `Tuning::machine`.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("nt-sysctl".into())
        .spawn(move || {
            let out = std::process::Command::new("/usr/sbin/sysctl")
                .args(["-n", "hw.memsize"])
                .stdin(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .output()
                .ok()
                .and_then(|o| parse_u64(&o.stdout));
            let _ = tx.send(out);
        })
        .ok()?;
    rx.recv_timeout(std::time::Duration::from_secs(2)).ok()?
}

/// A decimal number with surrounding whitespace.
#[cfg(any(target_os = "macos", test))]
fn parse_u64(bytes: &[u8]) -> Option<u64> {
    std::str::from_utf8(bytes).ok()?.trim().parse().ok()
}

/// No dependency-free way to read the memory size on other platforms (Windows): the store
/// buffer stays at its 64 MiB minimum there.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn os_total_ram() -> Option<u64> {
    None
}

#[cfg(any(target_os = "linux", all(test, unix)))]
mod cgroup {
    use std::num::NonZeroU64;
    use std::path::{Component, Path, PathBuf};

    use super::MachineInfo;

    const DEFAULT_MOUNT: &str = "/sys/fs/cgroup";

    fn membership(cgroup: &str) -> Option<&Path> {
        cgroup
            .lines()
            .filter_map(|line| line.strip_prefix("0::"))
            .map(Path::new)
            .find(|path| path.is_absolute())
    }

    fn mount_paths(line: &str) -> Option<(PathBuf, PathBuf)> {
        let (fields, fs) = line.split_once(" - ")?;
        if fs.split_ascii_whitespace().next()? != "cgroup2" {
            return None;
        }
        let mut fields = fields.split_ascii_whitespace().skip(3);
        let decode = |field: &str| {
            // mountinfo escapes whitespace and backslash. Decode backslash last so a
            // literal sequence such as `\040` in a filename is only decoded once.
            PathBuf::from(
                field
                    .replace(r"\040", " ")
                    .replace(r"\011", "\t")
                    .replace(r"\012", "\n")
                    .replace(r"\134", "\\"),
            )
        };
        let root = decode(fields.next()?);
        let mount = decode(fields.next()?);
        (root.is_absolute() && mount.is_absolute() && !has_parent(&mount)).then_some((root, mount))
    }

    fn has_parent(path: &Path) -> bool {
        path.components().any(|part| part == Component::ParentDir)
    }

    fn directories(
        path: &Path,
        mountinfo: &str,
        is_dir: impl Fn(&Path) -> bool,
    ) -> (PathBuf, PathBuf) {
        let candidate = |(root, mount): (PathBuf, PathBuf)| {
            // A bind mount can expose a subtree. In a private namespace the membership
            // can also be relative to the namespace root already.
            let relative = path.strip_prefix(&root);
            let mapped = relative.is_ok();
            let suffix = relative.or_else(|_| path.strip_prefix("/")).ok();
            let leaf = suffix
                .filter(|p| !has_parent(p))
                .map(|p| mount.join(p))
                .filter(|p| is_dir(p));
            // Prefer a visible leaf, then a matching and broad mount so we see its ancestors.
            let rank = (leaf.is_none(), !mapped, root.components().count());
            (rank, leaf.unwrap_or_else(|| mount.clone()), mount)
        };
        let (_, leaf, mount) = mountinfo
            .lines()
            .filter_map(mount_paths)
            .map(candidate)
            .min_by_key(|(rank, _, _)| *rank)
            .unwrap_or_else(|| candidate((PathBuf::from("/"), PathBuf::from(DEFAULT_MOUNT))));
        (leaf, mount)
    }

    fn cpu_limit(value: &str) -> Option<usize> {
        let mut fields = value.split_ascii_whitespace();
        let quota = fields.next()?.parse::<u64>().ok()?;
        let period = fields.next()?.parse::<NonZeroU64>().ok()?;
        let cores = quota.div_ceil(period.get()).max(1);
        fields
            .next()
            .is_none()
            .then(|| usize::try_from(cores).unwrap_or(usize::MAX))
    }

    pub(super) fn constrain(
        mut machine: MachineInfo,
        read: impl Fn(&Path) -> Option<String>,
        is_dir: impl Fn(&Path) -> bool,
    ) -> MachineInfo {
        let cgroup = read(Path::new("/proc/self/cgroup")).unwrap_or_default();
        let Some(path) = membership(&cgroup) else {
            return machine;
        };
        let mountinfo = read(Path::new("/proc/self/mountinfo")).unwrap_or_default();
        let (leaf, mount) = directories(path, &mountinfo, is_dir);
        for dir in leaf.ancestors().take_while(|dir| dir.starts_with(&mount)) {
            for file in ["memory.max", "memory.high"] {
                if let Some(bytes) = read(&dir.join(file)).and_then(|s| s.trim().parse().ok()) {
                    machine.ram_bytes = Some(machine.ram_bytes.map_or(bytes, |ram| ram.min(bytes)));
                }
            }
            if let Some(cores) = read(&dir.join("cpu.max")).and_then(|s| cpu_limit(&s)) {
                machine.cores = machine.cores.min(cores);
            }
        }
        machine
    }

    #[cfg(test)]
    mod tests;
}

/// `MemTotal` of `/proc/meminfo` in bytes.
#[cfg(any(target_os = "linux", test))]
fn parse_meminfo(s: &str) -> Option<u64> {
    let line = s.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * MIB;

    #[test]
    fn table_of_machines() {
        // (cores, ram GiB, fd) -> (workers, hashers, disks, store MiB, conns)
        type Want = (usize, usize, usize, usize, usize);
        let rows: &[(usize, Option<u64>, Option<u64>, Want)] = &[
            (2, Some(4), Some(10_240), (4, 2, 4, 64, 500)),
            (4, Some(8), Some(10_240), (4, 2, 4, 64, 500)),
            (8, Some(16), Some(10_240), (4, 4, 4, 128, 500)),
            (16, Some(64), Some(10_240), (4, 8, 4, 128, 1000)),
            (32, Some(64), Some(1 << 20), (8, 16, 8, 128, 2000)),
            (64, Some(256), Some(1 << 20), (16, 16, 8, 128, 4000)),
            (128, Some(256), None, (16, 16, 8, 128, 4000)),
            (16, None, Some(10_240), (4, 8, 4, 64, 1000)),
            (8, Some(16), Some(256), (4, 4, 4, 128, 200)),
            (32, Some(64), Some(1000), (8, 16, 8, 128, 600)),
            (0, None, None, (4, 2, 4, 64, 500)),
        ];
        for (cores, ram, fd, want) in rows {
            let t = Tuning::for_machine(*cores, ram.map(|g| g * GIB), *fd);
            let got = (
                t.worker_threads,
                t.hasher_threads,
                t.disk_threads,
                t.store_buffer_bytes / (1024 * 1024),
                t.max_connections,
            );
            assert_eq!(got, *want, "cores {cores} ram {ram:?} fd {fd:?}");
        }
    }

    #[test]
    fn store_buffer_is_clamped_to_64_128_mib() {
        let mib = |ram: u64| default_store_buffer(ram) / (1024 * 1024);
        assert_eq!(mib(0), 64);
        assert_eq!(mib(2 * GIB), 64);
        assert_eq!(mib(8 * GIB), 64);
        assert_eq!(mib(12 * GIB), 96);
        assert_eq!(mib(16 * GIB), 128);
        assert_eq!(mib(24 * GIB), 128);
        assert_eq!(mib(64 * GIB), 128);
        assert_eq!(mib(u64::MAX), 128);
    }

    #[test]
    fn bounds_hold_for_any_input() {
        for cores in [0, 1, 3, 5, 7, 9, 24, 1000] {
            for ram in [None, Some(0), Some(GIB), Some(u64::MAX)] {
                for fd in [None, Some(0), Some(64), Some(u64::MAX)] {
                    let t = Tuning::for_machine(cores, ram, fd);
                    assert!((4..=16).contains(&t.worker_threads));
                    assert!((2..=16).contains(&t.hasher_threads));
                    assert!((4..=8).contains(&t.disk_threads));
                    assert!(
                        (MIN_STORE_BUFFER_BYTES..=MAX_STORE_BUFFER_BYTES)
                            .contains(&t.store_buffer_bytes)
                    );
                    assert!((200..=4000).contains(&t.max_connections));
                }
            }
        }
    }

    #[test]
    fn sysctl_output_is_parsed() {
        assert_eq!(parse_u64(b"17179869184\n"), Some(17_179_869_184));
        assert_eq!(parse_u64(b""), None);
        assert_eq!(parse_u64(b"sysctl: unknown\n"), None);
        assert_eq!(parse_u64(&[0xff, 0xfe]), None);
    }

    #[test]
    fn meminfo_is_parsed() {
        let s = "MemTotal:       16318412 kB\nMemFree:  1 kB\n";
        assert_eq!(parse_meminfo(s), Some(16_318_412 * 1024));
        assert_eq!(parse_meminfo("MemFree: 1 kB\n"), None);
        assert_eq!(parse_meminfo("MemTotal: lots kB\n"), None);
    }

    #[test]
    fn detect_is_consistent_with_for_machine() {
        let m = Tuning::machine();
        assert_eq!(
            Tuning::detect(),
            Tuning::for_machine(m.cores, m.ram_bytes, m.fd_limit)
        );
    }
}
