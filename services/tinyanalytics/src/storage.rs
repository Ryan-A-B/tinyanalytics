use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use serde::Serialize;

pub(crate) const SESSION_BUFFER_CAPACITY: usize = 256 * 1024;
const LOCK_FILE_NAME: &str = ".tinyanalytics.lock";
const TEMP_DIRECTORY_NAME: &str = "temp";

#[derive(Clone)]
pub(crate) struct StorageHandle {
    root: Arc<PathBuf>,
}

pub(crate) struct StorageRuntime {
    handle: StorageHandle,
    lock_file: Option<File>,
}

pub(crate) struct SessionJournal {
    root: Arc<PathBuf>,
    temporary_path: PathBuf,
    final_path: PathBuf,
    file: Option<File>,
    buffer: Vec<u8>,
}

impl StorageRuntime {
    pub(crate) fn open(root: PathBuf) -> Result<Self, String> {
        std::fs::create_dir_all(&root)
            .map_err(|error| format!("failed to create storage root {}: {error}", root.display()))?;

        let lock_path = root.join(LOCK_FILE_NAME);
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|error| format!("failed to open storage lock {}: {error}", lock_path.display()))?;
        lock_file
            .try_lock_exclusive()
            .map_err(|error| format!("storage root {} is already in use: {error}", root.display()))?;

        Ok(Self {
            handle: StorageHandle {
                root: Arc::new(root),
            },
            lock_file: Some(lock_file),
        })
    }

    pub(crate) fn handle(&self) -> StorageHandle {
        self.handle.clone()
    }

    pub(crate) async fn shutdown(&mut self) -> Result<(), String> {
        if let Some(lock_file) = self.lock_file.take() {
            let _ = FileExt::unlock(&lock_file);
        }
        Ok(())
    }
}

impl StorageHandle {
    pub(crate) fn create_journal(
        &self,
        session_id: u64,
        started_at_millis: i64,
    ) -> Result<SessionJournal, String> {
        let (year, month, day, hour, minute, second) = utc_path_parts_from_millis(started_at_millis)?;
        let final_path = self.root.join(format!(
            "sessions/{year:04}/{month:02}/{day:02}/T{hour:02}{minute:02}{second:02}-{session_id}.jsonl"
        ));
        let temporary_path = self
            .root
            .join(TEMP_DIRECTORY_NAME)
            .join(format!("{session_id}.jsonl"));
        if temporary_path.exists() || final_path.exists() {
            return Err(format!("session file already exists for session {session_id}"));
        }

        Ok(SessionJournal {
            root: self.root.clone(),
            temporary_path,
            final_path,
            file: None,
            buffer: Vec::with_capacity(SESSION_BUFFER_CAPACITY),
        })
    }
}

impl SessionJournal {
    pub(crate) fn append_record<T: Serialize>(&mut self, record: &T) -> Result<(), String> {
        serde_json::to_writer(&mut *self, record)
            .map_err(|error| format!("failed to serialize session record: {error}"))?;
        self.write_all(b"\n")
            .map_err(|error| format!("failed to terminate session record: {error}"))
    }

    pub(crate) fn finish(mut self) -> Result<(), String> {
        self.spill()
            .map_err(|error| format!("failed to write final session bytes: {error}"))?;
        self.file.take();

        let final_parent = self
            .final_path
            .parent()
            .unwrap_or_else(|| self.root.as_path());
        std::fs::create_dir_all(final_parent).map_err(|error| {
            format!(
                "failed to create session partition {}: {error}",
                final_parent.display()
            )
        })?;
        if self.final_path.exists() {
            return Err(format!(
                "refusing to replace completed session file {}",
                self.final_path.display()
            ));
        }
        std::fs::rename(&self.temporary_path, &self.final_path).map_err(|error| {
            format!(
                "failed to publish session {} as {}: {error}",
                self.temporary_path.display(),
                self.final_path.display()
            )
        })?;
        Ok(())
    }

    fn ensure_file(&mut self) -> std::io::Result<&mut File> {
        if self.file.is_none() {
            let parent = self
                .temporary_path
                .parent()
                .unwrap_or_else(|| self.root.as_path());
            std::fs::create_dir_all(parent)?;
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&self.temporary_path)?;
            if let Err(error) = file.try_lock_exclusive() {
                drop(file);
                let _ = std::fs::remove_file(&self.temporary_path);
                return Err(error);
            }
            self.file = Some(file);
        }
        Ok(self.file.as_mut().expect("session file was initialized"))
    }

    fn spill(&mut self) -> std::io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        self.ensure_file()?;
        self.file
            .as_mut()
            .expect("session file was initialized")
            .write_all(&self.buffer)?;
        self.buffer.clear();
        Ok(())
    }
}

impl Write for SessionJournal {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let original_length = bytes.len();
        while !bytes.is_empty() {
            if self.buffer.len() == SESSION_BUFFER_CAPACITY {
                self.spill()?;
            }
            let remaining = SESSION_BUFFER_CAPACITY - self.buffer.len();
            let copy_length = remaining.min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..copy_length]);
            bytes = &bytes[copy_length..];
        }
        Ok(original_length)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn now_utc_millis() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_millis(0));
    duration.as_millis().min(i64::MAX as u128) as i64
}

fn utc_path_parts_from_millis(
    unix_millis: i64,
) -> Result<(i32, u32, u32, u32, u32, u32), String> {
    if unix_millis < 0 {
        return Err("session start time precedes the Unix epoch".to_string());
    }
    let days_since_epoch = unix_millis / 86_400_000;
    let millis_of_day = unix_millis % 86_400_000;
    let hour = (millis_of_day / 3_600_000) as u32;
    let minute = ((millis_of_day % 3_600_000) / 60_000) as u32;
    let second = ((millis_of_day % 60_000) / 1_000) as u32;
    let (year, month, day) = civil_date_from_days(days_since_epoch);
    Ok((year, month, day, hour, minute, second))
}

fn civil_date_from_days(days_since_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year =
        day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    (year as i32, month as u32, day as u32)
}

pub(crate) fn remove_stale_temporary_files(
    root: &Path,
    minimum_age: Duration,
) -> Result<usize, String> {
    let temporary_root = root.join(TEMP_DIRECTORY_NAME);
    if !temporary_root.exists() {
        return Ok(0);
    }

    let now = SystemTime::now();
    let mut removed = 0usize;
    visit_jsonl_files(&temporary_root, &mut |path| {
        let modified = path
            .metadata()
            .and_then(|metadata| metadata.modified())
            .map_err(|error| format!("failed to inspect {}: {error}", path.display()))?;
        if now.duration_since(modified).unwrap_or_default() < minimum_age {
            return Ok(());
        }

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|error| format!("failed to open {} for cleanup: {error}", path.display()))?;
        match file.try_lock_exclusive() {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) => {
                return Err(format!(
                    "failed to lock temporary session {}: {error}",
                    path.display()
                ));
            }
        }
        let _ = FileExt::unlock(&file);
        drop(file);

        match std::fs::remove_file(path) {
            Ok(()) => removed = removed.saturating_add(1),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("failed to remove {}: {error}", path.display()));
            }
        }
        Ok(())
    })?;
    Ok(removed)
}

fn visit_jsonl_files(
    directory: &Path,
    visitor: &mut impl FnMut(&Path) -> Result<(), String>,
) -> Result<(), String> {
    for entry in std::fs::read_dir(directory)
        .map_err(|error| format!("failed to read {}: {error}", directory.display()))?
    {
        let entry = entry.map_err(|error| format!("failed to read directory entry: {error}"))?;
        let path = entry.path();
        if path.is_dir() {
            visit_jsonl_files(&path, visitor)?;
        } else if path.extension().and_then(|value| value.to_str()) == Some("jsonl") {
            visitor(&path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn utc_path_parts_for_test(
    unix_millis: i64,
) -> Result<(i32, u32, u32, u32, u32, u32), String> {
    utc_path_parts_from_millis(unix_millis)
}
