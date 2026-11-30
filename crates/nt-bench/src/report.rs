//! Human-readable and JSON rendering of [`RunReport`] (JSON is hand-written, no serde).

use std::fmt::Write as _;

use crate::scenario::RunReport;

/// `1536` -> `"1.5 KiB"`.
#[must_use]
pub fn human_bytes(b: f64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{v:.0} B")
    } else {
        format!("{v:.1} {}", UNITS[u])
    }
}

/// Multi-line human summary plus a per-leecher/torrent table (capped at 25 rows).
#[must_use]
pub fn table(r: &RunReport) -> String {
    let sc = &r.scenario;
    let mut s = String::new();
    let _ = writeln!(
        s,
        "scenario {}: {} seeder(s), {} leecher(s), {} torrent(s) x {} ({} files, {} pieces of {})",
        sc.name,
        sc.seeders,
        sc.leechers,
        sc.torrents,
        human_bytes(r.bytes_per_torrent as f64),
        sc.layout.sizes.len(),
        r.pieces_per_torrent,
        human_bytes(f64::from(sc.piece_len)),
    );
    let _ = writeln!(
        s,
        "  setup: generate {:.1}s, seeder hash-check {:.1}s (excluded from numbers below)",
        r.gen_secs, r.seed_check_secs
    );
    let _ = writeln!(
        s,
        "  {:<8} {:<8} {:>9} {:>6} {:>10}",
        "leecher", "torrent", "secs", "done", "hash-fail"
    );
    for t in r.timings.iter().take(25) {
        let _ = writeln!(
            s,
            "  {:<8} {:<8} {:>9.2} {:>6} {:>10}",
            t.leecher,
            t.torrent,
            t.secs,
            if t.completed { "yes" } else { "NO" },
            t.hash_failures
        );
    }
    if r.timings.len() > 25 {
        let _ = writeln!(s, "  ... {} more", r.timings.len() - 25);
    }
    let _ = writeln!(s, "  wall time:       {:.2}s", r.wall_secs);
    let _ = writeln!(
        s,
        "  throughput:      {}/s aggregate",
        human_bytes(r.aggregate_bytes_per_sec())
    );
    match r.fairness_spread() {
        Some(f) => {
            let _ = writeln!(
                s,
                "  fairness spread: {f:.2}x (slowest / fastest completion)"
            );
        }
        None => {
            let _ = writeln!(s, "  fairness spread: n/a");
        }
    }
    let _ = writeln!(s, "  hash failures:   {}", r.hash_failures());
    match r.cpu {
        Some(c) => {
            let _ = writeln!(
                s,
                "  cpu (process):   {:.2}s user + {:.2}s sys (seeders and leechers together)",
                c.user.as_secs_f64(),
                c.sys.as_secs_f64()
            );
        }
        None => {
            let _ = writeln!(s, "  cpu (process):   n/a on this platform");
        }
    }
    if let Some(k) = r.rss_kib {
        let _ = writeln!(s, "  rss:             {}", human_bytes(k as f64 * 1024.0));
    }
    let _ = writeln!(
        s,
        "  result:          {}",
        if r.complete() {
            "complete"
        } else {
            "INCOMPLETE (timeout)"
        }
    );
    s
}

fn esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                let _ = write!(o, "\\u{:04x}", c as u32);
            }
            c => o.push(c),
        }
    }
    o
}

fn opt(v: Option<f64>) -> String {
    v.map_or_else(|| "null".to_owned(), |v| format!("{v:.3}"))
}

/// One JSON line (no trailing newline) with all numbers of the run.
#[must_use]
pub fn json(r: &RunReport) -> String {
    let sc = &r.scenario;
    let mut s = String::new();
    let _ = write!(
        s,
        "{{\"scenario\":\"{}\",\"seeders\":{},\"leechers\":{},\"torrents\":{},\"files\":{},\
         \"piece_len\":{},\"bytes_per_torrent\":{},\"pieces_per_torrent\":{},\"mesh\":{},\
         \"complete\":{},\"wall_secs\":{:.3},\"aggregate_bytes_per_sec\":{:.0},\
         \"fairness_spread\":{},\"hash_failures\":{},\"gen_secs\":{:.3},\"seed_check_secs\":{:.3},\
         \"cpu_user_secs\":{},\"cpu_sys_secs\":{},\"rss_kib\":{},\"downloads\":[",
        esc(&sc.name),
        sc.seeders,
        sc.leechers,
        sc.torrents,
        sc.layout.sizes.len(),
        sc.piece_len,
        r.bytes_per_torrent,
        r.pieces_per_torrent,
        sc.mesh,
        r.complete(),
        r.wall_secs,
        r.aggregate_bytes_per_sec(),
        opt(r.fairness_spread()),
        r.hash_failures(),
        r.gen_secs,
        r.seed_check_secs,
        opt(r.cpu.map(|c| c.user.as_secs_f64())),
        opt(r.cpu.map(|c| c.sys.as_secs_f64())),
        r.rss_kib
            .map_or_else(|| "null".to_owned(), |k| k.to_string()),
    );
    for (i, t) in r.timings.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = write!(
            s,
            "{{\"leecher\":{},\"torrent\":{},\"secs\":{:.3},\"completed\":{},\"hash_failures\":{},\"downloaded\":{}}}",
            t.leecher, t.torrent, t.secs, t.completed, t.hash_failures, t.downloaded
        );
    }
    s.push_str("]}");
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn human() {
        assert_eq!(human_bytes(0.0), "0 B");
        assert_eq!(human_bytes(1536.0), "1.5 KiB");
    }

    #[test]
    fn escapes() {
        assert_eq!(esc("a\"b\\c\n"), "a\\\"b\\\\c\\u000a");
    }
}
