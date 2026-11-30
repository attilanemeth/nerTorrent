use std::sync::LazyLock;
use std::time::Instant;

use nt_core::{BLOCK_SIZE, Id32};
use nt_wire::v2hash::HashTree;

pub const PIECE_LENGTH: u32 = 2 * BLOCK_SIZE;
pub const BASE_LAYER: u32 = (PIECE_LENGTH / BLOCK_SIZE).ilog2();
pub const PIECE_LAYERS: [&[Id32]; 3] = [
    &[Id32([1; 32]), Id32([2; 32]), Id32([3; 32])],
    &[Id32([4; 32]), Id32([5; 32])],
    &[Id32([7; 32]); 35],
];

// Capture an opaque Instant once and reuse it as caller-supplied time for every input.
pub static START: LazyLock<Instant> = LazyLock::new(Instant::now);

pub fn fixture_trees() -> [HashTree; PIECE_LAYERS.len()] {
    PIECE_LAYERS.map(|layer| HashTree::from_layer(BASE_LAYER, layer).expect("valid fixture layer"))
}
