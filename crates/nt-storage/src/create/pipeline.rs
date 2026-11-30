use std::collections::VecDeque;
use std::fs::File;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, SyncSender};

use bytes::Bytes;
use nt_core::{Id32, PieceIndex};
use nt_hash::{HashAlgo, HashJob, HashOutput, HasherPool};
use nt_metainfo::builder::{BuildPlan, PieceRange, PlannedPiece, TorrentAssembler, V2Piece};
use nt_metainfo::merkle::LEAF_SIZE;

use crate::DiskPool;
use crate::file_storage::read_exact_at;

use super::input::FileSource;
use super::{BuildError, CancellationToken};

const READ_STEP: usize = 256 * 1024;
const IN_FLIGHT_BYTES: usize = 64 * 1024 * 1024;
static ZEROES: [u8; READ_STEP] = [0; READ_STEP];

pub(super) fn hash(
    plan: &BuildPlan,
    files: &Arc<[FileSource]>,
    workers: usize,
    cancellation: &CancellationToken,
    assembler: &mut TorrentAssembler<'_>,
    mut progress: impl FnMut(u64) -> Result<(), BuildError>,
) -> Result<usize, BuildError> {
    if plan.piece_count() == 0 {
        return Ok(0);
    }
    let job_count = u64::from(plan.piece_count()) * u64::from(plan.format().has_v1())
        + if plan.format().has_v2() {
            files
                .iter()
                .map(|file| file.length.div_ceil(LEAF_SIZE as u64))
                .sum()
        } else {
            0
        };
    let workers = workers.min(usize::try_from(job_count).unwrap_or(usize::MAX));
    let hasher = HasherPool::new(workers, workers * 4);
    if hasher.threads() == 0 {
        return Err(BuildError::HashPool);
    }

    let piece_length = plan.piece_length() as usize;
    let window = (IN_FLIGHT_BYTES / piece_length).clamp(1, hasher.threads() * 2);
    let disk = DiskPool::with_read_queue_bytes(1, 1, piece_length);
    let mut pieces = plan.pieces();
    let mut pending = VecDeque::with_capacity(window);
    let reader = PieceReader {
        files: Arc::clone(files),
        input_indices: plan.files().map(|(index, _)| index).collect(),
        current: None,
        cancellation: cancellation.clone(),
    };
    let mut reading = start_read(&disk, reader, pieces.next())?;
    while let Some(rx) = reading {
        let (reader, input) = rx.recv().map_err(|_| BuildError::DiskPool)??;
        // Start the next read before handing off hashes if it fits in the byte window.
        // At capacity, hand off the current piece before waiting so hashers stay busy.
        if pending.len() + 1 < window {
            reading = start_read(&disk, reader, pieces.next())?;
            pending.push_back(input.submit(&hasher, plan.format().has_v1(), cancellation)?);
        } else {
            pending.push_back(input.submit(&hasher, plan.format().has_v1(), cancellation)?);
            if let Some(piece) = pending.pop_front() {
                complete_piece(piece, assembler, cancellation, &mut progress)?;
            }
            reading = start_read(&disk, reader, pieces.next())?;
        }
    }
    while let Some(piece) = pending.pop_front() {
        complete_piece(piece, assembler, cancellation, &mut progress)?;
    }
    Ok(hasher.threads())
}

fn complete_piece(
    piece: PendingPiece,
    assembler: &mut TorrentAssembler<'_>,
    cancellation: &CancellationToken,
    progress: &mut impl FnMut(u64) -> Result<(), BuildError>,
) -> Result<(), BuildError> {
    cancellation.check()?;
    let content_len = piece.content_len;
    piece.collect(assembler)?;
    cancellation.check()?;
    progress(content_len as u64)
}

struct PieceReader {
    files: Arc<[FileSource]>,
    input_indices: Vec<usize>,
    current: Option<(usize, File)>,
    cancellation: CancellationToken,
}

type ReadResult = Result<(PieceReader, PieceData), BuildError>;

fn start_read(
    disk: &DiskPool,
    mut reader: PieceReader,
    piece: Option<PlannedPiece>,
) -> Result<Option<Receiver<ReadResult>>, BuildError> {
    let Some(piece) = piece else { return Ok(None) };
    reader.cancellation.check()?;
    let size = piece
        .ranges
        .iter()
        .map(|range| match range {
            PieceRange::File { range, .. } => (range.end - range.start) as usize,
            PieceRange::Zeroes(_) => 0,
        })
        .sum();
    let (tx, rx) = mpsc::sync_channel(1);
    if !disk.submit_create_read(size, move || {
        let result = reader.read(piece, size).map(|input| (reader, input));
        let _ = tx.send(result);
    }) {
        return Err(BuildError::DiskPool);
    }
    Ok(Some(rx))
}

impl PieceReader {
    fn read(&mut self, piece: PlannedPiece, size: usize) -> Result<PieceData, BuildError> {
        self.cancellation.check()?;
        let mut data = vec![0; size];
        let mut offset = 0;
        let mut padding = 0;
        for span in piece.ranges {
            let PieceRange::File { file_index, range } = span else {
                if let PieceRange::Zeroes(length) = span {
                    padding += length as usize;
                }
                continue;
            };
            let source = &self.files[self.input_indices[file_index]];
            let reader = match &self.current {
                Some((index, file)) if *index == file_index => file,
                _ => &self.current.insert((file_index, source.open()?)).1,
            };
            let length = (range.end - range.start) as usize;
            let mut file_offset = range.start;
            for chunk in data[offset..offset + length].chunks_mut(READ_STEP) {
                self.cancellation.check()?;
                read_exact_at(reader, chunk, file_offset).map_err(|err| source.io_error(err))?;
                file_offset += chunk.len() as u64;
            }
            if range.end == source.length {
                source.check_open_file(reader)?;
            }
            offset += length;
        }
        Ok(PieceData {
            index: piece.index,
            v2: piece.v2,
            data: data.into(),
            padding,
        })
    }
}

struct PieceData {
    index: PieceIndex,
    v2: Option<V2Piece>,
    data: Bytes,
    padding: usize,
}

impl PieceData {
    fn submit(
        self,
        pool: &HasherPool,
        has_v1: bool,
        cancellation: &CancellationToken,
    ) -> Result<PendingPiece, BuildError> {
        let count = self.v2.map_or(0, V2Piece::leaf_count) + usize::from(has_v1);
        let (tx, rx) = mpsc::sync_channel(count);
        if has_v1 {
            let mut chunks = vec![self.data.clone()];
            chunks.extend((0..self.padding).step_by(ZEROES.len()).map(|start| {
                Bytes::from_static(&ZEROES[..(self.padding - start).min(ZEROES.len())])
            }));
            submit_job(pool, cancellation, chunks, HashAlgo::Sha1, 0, &tx)?;
        }
        if let Some(piece) = self.v2 {
            for (slot, (_, range)) in piece.leaves().enumerate() {
                let start = slot * LEAF_SIZE;
                let end = start + (range.end - range.start) as usize;
                submit_job(
                    pool,
                    cancellation,
                    vec![self.data.slice(start..end)],
                    HashAlgo::Sha256,
                    slot,
                    &tx,
                )?;
            }
        }
        Ok(PendingPiece {
            rx,
            count,
            index: self.index,
            v2: self.v2,
            content_len: self.data.len(),
        })
    }
}

fn submit_job(
    pool: &HasherPool,
    cancellation: &CancellationToken,
    data: Vec<Bytes>,
    algo: HashAlgo,
    slot: usize,
    tx: &SyncSender<(usize, HashOutput)>,
) -> Result<(), BuildError> {
    cancellation.check()?;
    let tx = tx.clone();
    pool.submit_blocking(HashJob {
        data,
        algo,
        on_done: Box::new(move |hash| {
            let _ = tx.send((slot, hash));
        }),
    })
    .map_err(|_| BuildError::HashPool)
}

struct PendingPiece {
    rx: Receiver<(usize, HashOutput)>,
    count: usize,
    index: PieceIndex,
    v2: Option<V2Piece>,
    content_len: usize,
}

impl PendingPiece {
    fn collect(self, assembler: &mut TorrentAssembler<'_>) -> Result<(), BuildError> {
        let mut leaves = vec![Id32::default(); self.v2.map_or(0, V2Piece::leaf_count)];
        for _ in 0..self.count {
            let (slot, hash) = self.rx.recv().map_err(|_| BuildError::HashPool)?;
            match hash {
                HashOutput::Sha1(hash) => assembler.set_v1_piece(self.index, hash)?,
                HashOutput::Sha256(hash) => leaves[slot] = hash,
            }
        }
        if let Some(piece) = self.v2 {
            assembler.set_v2_leaves(piece.file_index, piece.piece_in_file, &leaves)?;
        }
        Ok(())
    }
}
