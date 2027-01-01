//! Fresh startup observations, with bounded I/O concurrency and fair file chunks.

use super::*;
use std::collections::VecDeque;
use std::ops::Range;

pub(super) const WORKERS: usize = 4;
pub(super) const CHUNK_ENTRIES: usize = 32;

pub(super) type StartupClaim = (TorrentId, Vec<(PathKind, ResolvedOutput)>);

struct Cursor {
    claim: usize,
    output: usize,
    entry: usize,
    chunk: usize,
}

struct Job {
    claim: usize,
    output: usize,
    entries: Range<usize>,
    chunk: usize,
}

#[derive(Default)]
struct Collected {
    chunks: Vec<(usize, Vec<TaggedPath<FileIdentity>>)>,
    error: Option<(usize, io::Error)>,
}

struct Work {
    ready: VecDeque<Cursor>,
    collected: Vec<Collected>,
}

impl Work {
    fn new(count: usize) -> Self {
        Self {
            ready: (0..count)
                .map(|claim| Cursor {
                    claim,
                    output: 0,
                    entry: 0,
                    chunk: 0,
                })
                .collect(),
            collected: (0..count).map(|_| Collected::default()).collect(),
        }
    }

    fn next(&mut self, claims: &[StartupClaim]) -> Option<Job> {
        while let Some(mut cursor) = self.ready.pop_front() {
            if self.collected[cursor.claim].error.is_some() {
                continue;
            }
            let outputs = &claims[cursor.claim].1;
            while cursor.output < outputs.len()
                && cursor.entry == outputs[cursor.output].1.entry_count()
            {
                cursor.output += 1;
                cursor.entry = 0;
            }
            let Some((_, output)) = outputs.get(cursor.output) else {
                continue;
            };
            let end = (cursor.entry + CHUNK_ENTRIES).min(output.entry_count());
            let job = Job {
                claim: cursor.claim,
                output: cursor.output,
                entries: cursor.entry..end,
                chunk: cursor.chunk,
            };
            cursor.entry = end;
            cursor.chunk += 1;
            // A large claim cannot occupy the queue ahead of every small claim.
            // Its next chunk can still run concurrently when few claims remain.
            self.ready.push_back(cursor);
            return Some(job);
        }
        None
    }

    fn finish(&mut self, job: Job, result: io::Result<Vec<TaggedPath<FileIdentity>>>) {
        let collected = &mut self.collected[job.claim];
        match result {
            Ok(paths) if collected.error.is_none() => collected.chunks.push((job.chunk, paths)),
            Ok(_) => {}
            Err(error) => {
                collected.chunks.clear();
                if collected
                    .error
                    .as_ref()
                    .is_none_or(|(chunk, _)| job.chunk < *chunk)
                {
                    collected.error = Some((job.chunk, error));
                }
            }
        }
    }
}

/// Keep only four probes (one ancestor-handle chain each), at most four chunks
/// in flight, and one scheduler cursor per claim. Completed observations occupy
/// O(total variants), as in the serial pass; chunk headers occupy
/// `O(variants / 64 + outputs)`. Flattening adds one contiguous TaggedPath allocation
/// for the current claim while its chunk allocations drain: at most the largest
/// claim's variant count in additional slots. Owned suffix strings move rather
/// than being cloned. No probe cache or directory handles survive this call.
///
/// The collector restores canonical file ordering before the caller indexes
/// and validates ownership. Only startup uses this collector: removal's
/// streaming conflict checks must retain their original early exits.
pub(super) fn observe(
    claims: &[StartupClaim],
    workers: usize,
    inspect: impl Fn(&mut ClaimProbe, &OutputPaths, Option<&Path>) -> io::Result<ClaimPath> + Sync,
) -> io::Result<Vec<io::Result<ClaimObservation<FileIdentity>>>> {
    assert!((1..=WORKERS).contains(&workers));
    let entries: usize = claims
        .iter()
        .flat_map(|(_, outputs)| outputs)
        .map(|(_, output)| output.entry_count())
        .sum();
    // Avoid thread setup for small libraries and provide a same-binary serial
    // reference that follows the original claim/output/file order.
    if workers == 1 || entries <= CHUNK_ENTRIES {
        let mut probe = ClaimProbe::default();
        return Ok(claims
            .iter()
            .map(|(_, outputs)| {
                let mut paths = Vec::new();
                for (kind, output) in outputs {
                    for entry in 0..output.entry_count() {
                        for variant in output.entry_variants(entry).expect("valid output entry") {
                            #[cfg(test)]
                            super::tests::OBSERVATIONS.with(|count| count.set(count.get() + 1));
                            let path = inspect(&mut probe, output, variant.as_deref())?;
                            paths.push(TaggedPath {
                                kind: *kind,
                                path: ObservedPath::from_claim(&path),
                            });
                        }
                    }
                }
                Ok(ClaimObservation::new(paths))
            })
            .collect());
    }

    let work = Mutex::new(Work::new(claims.len()));
    std::thread::scope(|scope| -> io::Result<()> {
        let mut handles = Vec::new();
        let mut first_error = None;
        for worker in 0..workers {
            #[cfg(test)]
            if tests::SPAWN_FAILURE_AFTER.with(|limit| limit.get()) == Some(worker) {
                first_error = Some(io::Error::other(
                    "injected observation worker spawn failure",
                ));
                break;
            }
            let work = &work;
            let inspect = &inspect;
            let spawned = std::thread::Builder::new()
                .name(format!("output-observe-{worker}"))
                .spawn_scoped(scope, move || {
                    let mut probe = ClaimProbe::default();
                    let mut attempts = 0;
                    loop {
                        let job = work
                            .lock()
                            .expect("startup observation work lock")
                            .next(claims);
                        let Some(job) = job else { break };
                        let (kind, output) = &claims[job.claim].1[job.output];
                        let result = (|| {
                            let mut paths = Vec::with_capacity(job.entries.len() * 2);
                            for entry in job.entries.clone() {
                                for variant in
                                    output.entry_variants(entry).expect("valid output entry")
                                {
                                    attempts += 1;
                                    let path = inspect(&mut probe, output, variant.as_deref())?;
                                    paths.push(TaggedPath {
                                        kind: *kind,
                                        path: ObservedPath::from_claim(&path),
                                    });
                                }
                            }
                            Ok(paths)
                        })();
                        work.lock()
                            .expect("startup observation work lock")
                            .finish(job, result);
                    }
                    attempts
                });
            match spawned {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    first_error = Some(error);
                    break;
                }
            }
        }
        // Explicitly join every worker, including after a spawn failure or a
        // panic. Dropping unjoined handles would let scope's implicit join
        // propagate a second panic instead of returning the initialization error.
        for handle in handles {
            match handle.join() {
                Ok(_attempts) => {
                    #[cfg(test)]
                    super::tests::OBSERVATIONS.with(|count| count.set(count.get() + _attempts));
                }
                Err(_) => {
                    first_error.get_or_insert_with(|| {
                        io::Error::other("startup output observation worker panicked")
                    });
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    })?;

    Ok(work
        .into_inner()
        .expect("all observation workers completed without poisoning the work lock")
        .collected
        .into_iter()
        .map(|mut collected| {
            if let Some((_, error)) = collected.error {
                return Err(error);
            }
            collected.chunks.sort_unstable_by_key(|(chunk, _)| *chunk);
            let count = collected.chunks.iter().map(|(_, paths)| paths.len()).sum();
            let mut paths = Vec::with_capacity(count);
            for (_, chunk) in collected.chunks {
                paths.extend(chunk);
            }
            Ok(ClaimObservation::new(paths))
        })
        .collect())
}

#[cfg(test)]
mod tests;
