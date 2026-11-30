//! Process resource usage without `unsafe`, `libc` or new dependencies.
//!
//! - Linux: `/proc/self/stat` (utime/stime in clock ticks, assuming `CLK_TCK` = 100, which
//!   every mainstream kernel/libc reports) and `/proc/self/status` (`VmHWM`, peak RSS).
//! - macOS and other Unixes: shells out to `ps -o utime=,stime=,rss= -p <pid>` on our own
//!   pid. `ps` has 10 ms CPU resolution and reports the *current* RSS, not the peak.
//! - Elsewhere: `None`. External wrappers (`/usr/bin/time -l|-v`, see
//!   `scripts/compare.sh`) are the authoritative source for peak RSS and for other
//!   processes.

use std::process::Command;
use std::time::Duration;

/// User + system CPU time consumed by this process so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CpuTimes {
    /// User-mode time.
    pub user: Duration,
    /// Kernel-mode time.
    pub sys: Duration,
}

impl CpuTimes {
    /// `user + sys`.
    #[must_use]
    pub fn total(self) -> Duration {
        self.user + self.sys
    }

    /// `self - earlier`, saturating.
    #[must_use]
    pub fn since(self, earlier: Self) -> Self {
        Self {
            user: self.user.saturating_sub(earlier.user),
            sys: self.sys.saturating_sub(earlier.sys),
        }
    }
}

/// CPU time used by this process so far, if the platform lets us read it.
#[must_use]
pub fn cpu_times() -> Option<CpuTimes> {
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
        return parse_proc_stat(&stat);
    }
    let out = ps("utime=,stime=")?;
    let mut it = out.split_whitespace();
    Some(CpuTimes {
        user: parse_ps_time(it.next()?)?,
        sys: parse_ps_time(it.next()?)?,
    })
}

/// Resident set size in KiB: peak (`VmHWM`) on Linux, current elsewhere.
#[must_use]
pub fn rss_kib() -> Option<u64> {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
        return line.split_whitespace().nth(1)?.parse().ok();
    }
    ps("rss=")?.split_whitespace().next()?.parse().ok()
}

fn ps(fields: &str) -> Option<String> {
    let out = Command::new("ps")
        .args(["-o", fields, "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

fn parse_proc_stat(stat: &str) -> Option<CpuTimes> {
    // The comm field may contain spaces/parens; everything after the last ')' is fixed.
    let rest = &stat[stat.rfind(')')? + 1..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    // Fields after ')' start at field 3 (state); utime = field 14, stime = field 15.
    let ticks = |s: &str| s.parse::<u64>().ok().map(|t| Duration::from_millis(t * 10));
    Some(CpuTimes {
        user: ticks(f.get(11)?)?,
        sys: ticks(f.get(12)?)?,
    })
}

/// Parses `[[dd-]hh:]mm:ss[.ff]` as printed by `ps`.
fn parse_ps_time(s: &str) -> Option<Duration> {
    let (days, rest) = match s.split_once('-') {
        Some((d, r)) => (d.parse::<u64>().ok()?, r),
        None => (0, s),
    };
    let mut secs = 0.0f64;
    for part in rest.split(':') {
        secs = secs * 60.0 + part.parse::<f64>().ok()?;
    }
    Some(Duration::from_secs_f64(secs + days as f64 * 86400.0))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn parses_proc_stat() {
        let s = "123 (a b) c) S 1 2 3 4 5 6 7 8 9 10 250 30 0 0 20";
        let t = parse_proc_stat(s).unwrap();
        assert_eq!(t.user, Duration::from_millis(2500));
        assert_eq!(t.sys, Duration::from_millis(300));
    }

    #[test]
    fn parses_ps_time() {
        assert_eq!(parse_ps_time("0:01.50"), Some(Duration::from_millis(1500)));
        assert_eq!(parse_ps_time("1:02:03.00"), Some(Duration::from_secs(3723)));
        assert_eq!(
            parse_ps_time("1-00:00:01"),
            Some(Duration::from_secs(86401))
        );
        assert_eq!(parse_ps_time("x"), None);
    }

    #[test]
    fn reads_own_usage() {
        // Both are best-effort; where supported they must be sane.
        if let Some(r) = rss_kib() {
            assert!(r > 0);
        }
        if let Some(a) = cpu_times() {
            let b = cpu_times().unwrap_or(a);
            assert!(b.total() >= a.total());
        }
    }
}
