//! Transmission file projections and ordered file selection arguments.

use nt_api::TorrentId;
use nt_engine::Engine;
use nt_engine::files::{
    FilePriority, FileSelectionAction, FileSelectionEdit, FileTable, FileTableRequest,
};
use serde_json::{Map, Value};

use super::arguments::invalid;

// Bound both the engine samples held by one request and the JSON values they can produce.
const MAX_FILE_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const FILE_ROW_BYTES: usize = 160;
// Clients such as transmission-remote-gtk request the whole library's file arrays.
// Bound rows by the existing byte budget rather than a smaller, independent cap.
const MAX_FILE_ROWS: usize = MAX_FILE_RESPONSE_BYTES / FILE_ROW_BYTES;
const FILE_LIMIT: &str = "too many files requested";

pub(super) struct ResponseBudget {
    rows: usize,
    bytes: usize,
}

impl Default for ResponseBudget {
    fn default() -> Self {
        Self {
            rows: MAX_FILE_ROWS,
            bytes: MAX_FILE_RESPONSE_BYTES,
        }
    }
}

impl ResponseBudget {
    pub fn projection(&self, names: bool, completed_bytes: bool) -> FileTableRequest {
        FileTableRequest {
            max_rows: self.rows,
            max_bytes: self.bytes,
            // Allow for all four arrays, their numeric values, and punctuation per file.
            row_cost: FILE_ROW_BYTES,
            // A UTF-8 byte in a JSON string can expand into a six-byte escape.
            path_byte_cost: if names { 6 } else { 0 },
            completed_bytes,
        }
    }

    pub fn charge(&mut self, files: &FileTable) -> Result<(), String> {
        let count = files.count.unwrap_or_default();
        if count != files.rows.len() {
            return Err(FILE_LIMIT.into());
        }
        let rows = self.rows.checked_sub(count).ok_or(FILE_LIMIT)?;
        let bytes = self.bytes.checked_sub(files.cost).ok_or(FILE_LIMIT)?;
        self.rows = rows;
        self.bytes = bytes;
        Ok(())
    }
}

pub(super) fn wanted(priority: FilePriority) -> bool {
    priority != FilePriority::Skip
}

pub(super) fn priority_number(priority: FilePriority) -> i8 {
    match priority {
        FilePriority::Low => -1,
        FilePriority::Normal | FilePriority::Skip => 0,
        FilePriority::High => 1,
    }
}

#[derive(Debug, Clone)]
pub(super) struct Edits(Vec<FileSelectionEdit>);

impl Edits {
    pub fn parse(args: &Map<String, Value>) -> Result<Self, String> {
        use FileSelectionAction::{High, Low, Normal, Wanted};

        let mut edits = Vec::new();
        // This is the order of the file setters in Transmission 4.0.6.
        for (key, action) in [
            ("files-unwanted", Wanted(false)),
            ("files-wanted", Wanted(true)),
            ("priority-high", High),
            ("priority-low", Low),
            ("priority-normal", Normal),
        ] {
            let Some(list) = args.get(key).filter(|value| !value.is_null()) else {
                continue;
            };
            let indices = list
                .as_array()
                .ok_or_else(|| invalid(key))?
                .iter()
                .map(|index| {
                    index
                        .as_u64()
                        .or_else(|| index.as_i64().map(|_| u64::MAX))
                        .ok_or_else(|| invalid(key))
                })
                .collect::<Result<Vec<_>, _>>()?;
            edits.push(FileSelectionEdit { action, indices });
        }
        Ok(Self(edits))
    }

    pub async fn apply(&self, engine: &Engine, id: TorrentId) -> Result<(), String> {
        if self.0.is_empty() {
            return Ok(());
        }
        engine
            .edit_file_selection(id, self.0.clone())
            .await
            .map_err(|error| error.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_engine::files::FileTableRow;

    #[test]
    fn response_budget_carries_row_and_path_costs_across_torrents() {
        let mut budget = ResponseBudget {
            rows: 2,
            bytes: 2 * FILE_ROW_BYTES + 60,
        };
        let row = FileTableRow {
            path: "root/a".into(),
            size: 1,
            completed_bytes: 0,
            priority: FilePriority::Normal,
        };
        let cost = FILE_ROW_BYTES + 6 * row.path.len();
        budget
            .charge(&FileTable {
                count: Some(1),
                rows: vec![row],
                cost,
            })
            .unwrap();
        let projection = budget.projection(false, false);
        assert_eq!(projection.max_rows, 1);
        assert_eq!(projection.max_bytes, FILE_ROW_BYTES + 24);
        assert_eq!(projection.path_byte_cost, 0);
        assert!(!projection.completed_bytes);
    }

    #[test]
    fn response_budget_rejects_truncated_or_oversized_tables_without_partial_charges() {
        let row = || FileTableRow {
            path: "root/a".into(),
            size: 1,
            completed_bytes: 0,
            priority: FilePriority::Normal,
        };
        let mut budget = ResponseBudget {
            rows: 2,
            bytes: FILE_ROW_BYTES,
        };
        for table in [
            FileTable {
                count: Some(2),
                rows: vec![row()],
                cost: FILE_ROW_BYTES,
            },
            FileTable {
                count: Some(1),
                rows: vec![row()],
                cost: FILE_ROW_BYTES + 1,
            },
        ] {
            assert_eq!(budget.charge(&table), Err(FILE_LIMIT.into()));
            let remaining = budget.projection(true, true);
            assert_eq!(remaining.max_rows, 2);
            assert_eq!(remaining.max_bytes, FILE_ROW_BYTES);
        }
        budget
            .charge(&FileTable {
                count: Some(1),
                rows: vec![row()],
                cost: FILE_ROW_BYTES,
            })
            .unwrap();
        assert_eq!(budget.projection(false, false).max_bytes, 0);
    }
}
