use std::ffi::OsStr;
use std::fs::{self, File, Metadata};
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use nt_metainfo::builder::{
    BuildError as PlanError, BuildPlan, InputFile, validate_component, validate_path,
};
use nt_metainfo::{MAX_FILES, MAX_NAME_BYTES, MAX_PATH_DEPTH};

use super::{BuildError, BuildInput, BuildOptions, CancellationToken};

pub(super) struct FileSource {
    path: PathBuf,
    pub length: u64,
    modified: Option<SystemTime>,
}

impl FileSource {
    pub fn open(&self) -> Result<File, BuildError> {
        self.check_path()?;
        let file = File::open(&self.path).map_err(|e| self.io_error(e))?;
        self.check_open_file(&file)?;
        Ok(file)
    }

    pub fn check_path(&self) -> Result<(), BuildError> {
        self.check_metadata(&fs::symlink_metadata(&self.path).map_err(|e| self.io_error(e))?)
    }

    pub(super) fn check_open_file(&self, file: &File) -> Result<(), BuildError> {
        self.check_metadata(&file.metadata().map_err(|e| self.io_error(e))?)
    }

    fn check_metadata(&self, metadata: &Metadata) -> Result<(), BuildError> {
        if !metadata.is_file()
            || metadata.len() != self.length
            || metadata.modified().ok() != self.modified
        {
            return Err(BuildError::SourceChanged(self.path.clone()));
        }
        Ok(())
    }

    pub fn io_error(&self, source: io::Error) -> BuildError {
        io_error(&self.path, source)
    }
}

pub(super) fn scan(
    input: BuildInput,
    options: &BuildOptions,
    cancellation: &CancellationToken,
) -> Result<(BuildPlan, Vec<FileSource>), BuildError> {
    let name_override = options.metainfo.name.as_deref();
    if let Some(name) = name_override {
        validate_component(name)?;
    }
    let mut scan = Scan {
        plan_files: Vec::new(),
        options,
        cancellation,
        files: Vec::new(),
        path_bytes: 0,
    };
    let (name, single_file) = match input {
        BuildInput::Path(path) => scan.scan_path(&normalized_path(&path))?,
        BuildInput::Files { name, files } => {
            if name_override.is_none() {
                validate_component(&name)?;
            }
            for entry in files {
                cancellation.check()?;
                validate_path(&entry.path)?;
                if options.ignore_hidden && entry.path.iter().any(|part| part.starts_with('.')) {
                    continue;
                }
                let source = normalized_path(&entry.source);
                if let Some(metadata) = scan.metadata(&source)? {
                    scan.add_file(entry.path, source, &metadata)?;
                }
            }
            (name, false)
        }
    };
    let plan = if single_file {
        BuildPlan::single(name, scan.files[0].length, options.metainfo.clone())?
    } else {
        BuildPlan::multi(name, scan.plan_files, options.metainfo.clone())?
    };
    Ok((plan, scan.files))
}

struct Scan<'a> {
    options: &'a BuildOptions,
    cancellation: &'a CancellationToken,
    plan_files: Vec<InputFile>,
    files: Vec<FileSource>,
    path_bytes: usize,
}

impl Scan<'_> {
    fn scan_path(&mut self, path: &Path) -> Result<(String, bool), BuildError> {
        let metadata = self.metadata(path)?.ok_or(PlanError::NoFiles)?;
        let name = match (self.options.metainfo.name.as_ref(), path.file_name()) {
            (Some(name), _) => name.clone(),
            (None, Some(name)) => file_name(name)?,
            (None, None) => {
                let absolute = fs::canonicalize(path).map_err(|e| io_error(path, e))?;
                file_name(absolute.file_name().ok_or_else(|| invalid_path(path))?)?
            }
        };
        if metadata.is_dir() {
            self.walk(path, &mut Vec::new())?;
            return Ok((name, false));
        }
        self.add_file(vec![name.clone()], path.to_owned(), &metadata)?;
        Ok((name, true))
    }

    fn walk(&mut self, dir: &Path, path: &mut Vec<String>) -> Result<(), BuildError> {
        self.cancellation.check()?;
        for entry in fs::read_dir(dir).map_err(|e| io_error(dir, e))? {
            self.cancellation.check()?;
            let entry = entry.map_err(|e| io_error(dir, e))?;
            let name = entry.file_name();
            if self.options.ignore_hidden && name.as_encoded_bytes().starts_with(b".") {
                continue;
            }
            let source = entry.path();
            let Some(metadata) = self.metadata(&source)? else {
                continue;
            };
            if path.len() == MAX_PATH_DEPTH {
                return Err(PlanError::Limit("path depth").into());
            }
            path.push(file_name(&name)?);
            if metadata.is_dir() {
                self.walk(&source, path)?;
            } else {
                self.add_file(path.clone(), source, &metadata)?;
            }
            path.pop();
        }
        Ok(())
    }

    fn metadata(&self, path: &Path) -> Result<Option<Metadata>, BuildError> {
        let metadata = fs::symlink_metadata(path).map_err(|e| io_error(path, e))?;
        if metadata.is_symlink() {
            if self.options.reject_symlinks {
                return Err(BuildError::Symlink(path.to_owned()));
            }
            return Ok(None);
        }
        Ok(Some(metadata))
    }

    fn add_file(
        &mut self,
        path: Vec<String>,
        source: PathBuf,
        metadata: &Metadata,
    ) -> Result<(), BuildError> {
        if !metadata.is_file() {
            return Err(BuildError::FileType(source));
        }
        if metadata.len() > i64::MAX as u64 {
            return Err(PlanError::Limit("file length").into());
        }
        if self.files.len() >= MAX_FILES {
            return Err(PlanError::Limit("file count").into());
        }
        self.path_bytes += path.iter().map(String::len).sum::<usize>();
        if self.path_bytes > MAX_NAME_BYTES {
            return Err(PlanError::Limit("total path bytes").into());
        }
        self.plan_files.push(InputFile::new(path, metadata.len()));
        self.files.push(FileSource {
            path: source,
            length: metadata.len(),
            modified: metadata.modified().ok(),
        });
        Ok(())
    }
}

fn file_name(name: &OsStr) -> Result<String, BuildError> {
    let name = name.to_str().ok_or_else(|| invalid_path(Path::new(name)))?;
    validate_component(name)?;
    Ok(name.to_owned())
}

fn normalized_path(path: &Path) -> PathBuf {
    // A trailing slash on a symlink to a directory can make symlink_metadata follow it.
    path.components().collect()
}

fn invalid_path(path: &Path) -> BuildError {
    PlanError::InvalidPath(path.to_string_lossy().into_owned()).into()
}

fn io_error(path: &Path, source: io::Error) -> BuildError {
    BuildError::Io {
        path: path.to_owned(),
        source,
    }
}
