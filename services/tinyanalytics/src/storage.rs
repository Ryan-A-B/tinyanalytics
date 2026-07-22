use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fs2::FileExt;

use crate::id::Id128;
use crate::parser::encode_long;

pub(crate) const SESSION_BUFFER_CAPACITY: usize = 256 * 1024;
const COPY_BUFFER_CAPACITY: usize = 8 * 1024;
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
    spool_path: Option<PathBuf>,
    publishing_path: Option<PathBuf>,
    final_path: Option<PathBuf>,
    spool_file: Option<File>,
    buffer: Vec<u8>,
    buffer_capacity: usize,
    object_count: i64,
    payload_size: i64,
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

        let temporary_root = root.join(TEMP_DIRECTORY_NAME);
        if temporary_root.exists() {
            std::fs::remove_dir_all(&temporary_root).map_err(|error| {
                format!("failed to clear temporary directory {}: {error}", temporary_root.display())
            })?;
        }
        std::fs::create_dir(&temporary_root).map_err(|error| {
            format!("failed to create temporary directory {}: {error}", temporary_root.display())
        })?;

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
    pub(crate) fn create_journal(&self, buffer_capacity: usize) -> SessionJournal {
        let mut buffer = Vec::with_capacity(buffer_capacity);
        // Commit the configured reusable allocation at startup, not on first traffic.
        buffer.resize(buffer_capacity, 0);
        std::hint::black_box(buffer.as_slice());
        buffer.clear();
        SessionJournal {
            root: self.root.clone(),
            spool_path: None,
            publishing_path: None,
            final_path: None,
            spool_file: None,
            buffer,
            buffer_capacity,
            object_count: 0,
            payload_size: 0,
        }
    }
}

impl SessionJournal {
    pub(crate) fn reset(
        &mut self,
        session_id: Id128,
        started_at_millis: i64,
    ) -> Result<(), String> {
        self.abandon();
        let (year, month, day, hour, minute, second) = utc_path_parts_from_millis(started_at_millis)?;
        let temporary_root = self.root.join(TEMP_DIRECTORY_NAME);
        self.spool_path = Some(temporary_root.join(format!("{session_id}.events")));
        self.publishing_path = Some(temporary_root.join(format!("{session_id}.block")));
        self.final_path = Some(self.root.join(format!(
            "sessions/{year:04}/{month:02}/{day:02}/T{hour:02}{minute:02}{second:02}-{session_id}.avro"
        )));
        Ok(())
    }
    pub(crate) fn append_event(&mut self, encoded_event: &[u8]) -> Result<(), String> {
        let event_size = i64::try_from(encoded_event.len())
            .map_err(|_| "event length exceeds long range".to_string())?;
        let next_count = self
            .object_count
            .checked_add(1)
            .ok_or_else(|| "session object count exceeds long range".to_string())?;
        let next_size = self
            .payload_size
            .checked_add(event_size)
            .ok_or_else(|| "session payload size exceeds long range".to_string())?;

        self.write_all(encoded_event)
            .map_err(|error| format!("failed to append event bytes: {error}"))?;
        self.object_count = next_count;
        self.payload_size = next_size;
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> Result<(), String> {
        self.spill()
            .map_err(|error| format!("failed to write final session bytes: {error}"))?;

        let final_parent = self
            .final_path()
            .parent()
            .unwrap_or_else(|| self.root.as_path());
        std::fs::create_dir_all(final_parent).map_err(|error| {
            format!(
                "failed to create session partition {}: {error}",
                final_parent.display()
            )
        })?;
        let temporary_parent = self
            .publishing_path()
            .parent()
            .unwrap_or_else(|| self.root.as_path());
        std::fs::create_dir_all(temporary_parent).map_err(|error| {
            format!(
                "failed to create temporary directory {}: {error}",
                temporary_parent.display()
            )
        })?;
        let mut publishing_file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(self.publishing_path())
            .map_err(|error| {
                format!(
                    "failed to create publishing file {}: {error}",
                    self.publishing_path().display()
                )
            })?;
        let mut header = Vec::with_capacity(20);
        encode_long(self.object_count, &mut header);
        encode_long(self.payload_size, &mut header);
        publishing_file
            .write_all(&header)
            .map_err(|error| format!("failed to write session block header: {error}"))?;

        let copied = if let Some(spool_file) = self.spool_file.as_mut() {
            spool_file
                .seek(SeekFrom::Start(0))
                .map_err(|error| format!("failed to rewind session spool: {error}"))?;
            copy_bytes(spool_file, &mut publishing_file)?
        } else {
            0
        };
        if copied != self.payload_size as u64 {
            return Err(format!(
                "session spool size mismatch: expected {}, copied {copied}",
                self.payload_size
            ));
        }

        drop(publishing_file);
        std::fs::rename(self.publishing_path(), self.final_path()).map_err(|error| {
            format!(
                "failed to publish session {} as {}: {error}",
                self.publishing_path().display(),
                self.final_path().display()
            )
        })?;

        self.spool_file.take();
        let _ = std::fs::remove_file(self.spool_path());
        self.clear_logical();
        Ok(())
    }

    pub(crate) fn abandon(&mut self) {
        self.spool_file.take();
        let spool_path = self.spool_path.take();
        let publishing_path = self.publishing_path.take();
        self.clear_logical();
        remove_abandoned_file(spool_path.as_deref());
        remove_abandoned_file(publishing_path.as_deref());
    }

    fn clear_logical(&mut self) {
        self.buffer.clear();
        self.object_count = 0;
        self.payload_size = 0;
        self.spool_path = None;
        self.publishing_path = None;
        self.final_path = None;
    }

    fn spool_path(&self) -> &PathBuf { self.spool_path.as_ref().expect("journal is active") }
    fn publishing_path(&self) -> &PathBuf { self.publishing_path.as_ref().expect("journal is active") }
    fn final_path(&self) -> &PathBuf { self.final_path.as_ref().expect("journal is active") }

    #[cfg(test)]
    pub(crate) fn buffer_identity(&self) -> (*const u8, usize) {
        (self.buffer.as_ptr(), self.buffer.capacity())
    }

    fn ensure_spool_file(&mut self) -> std::io::Result<&mut File> {
        if self.spool_file.is_none() {
            let parent = self
                .spool_path()
                .parent()
                .unwrap_or_else(|| self.root.as_path());
            std::fs::create_dir_all(parent)?;
            let file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(self.spool_path())?;
            self.spool_file = Some(file);
        }
        Ok(self
            .spool_file
            .as_mut()
            .expect("session spool was initialized"))
    }

    fn spill(&mut self) -> std::io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        self.ensure_spool_file()?;
        self.spool_file
            .as_mut()
            .expect("session spool was initialized")
            .write_all(&self.buffer)?;
        self.buffer.clear();
        Ok(())
    }
}

fn remove_abandoned_file(path: Option<&std::path::Path>) {
    let Some(path) = path else { return };
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => eprintln!("failed to remove abandoned temporary file {}: {error}", path.display()),
    }
}

impl Write for SessionJournal {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let original_length = bytes.len();
        while !bytes.is_empty() {
            if self.buffer.len() == self.buffer_capacity {
                self.spill()?;
            }
            let remaining = self.buffer_capacity - self.buffer.len();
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

fn copy_bytes(reader: &mut File, writer: &mut File) -> Result<u64, String> {
    let mut buffer = [0u8; COPY_BUFFER_CAPACITY];
    let mut copied = 0u64;
    loop {
        let length = reader
            .read(&mut buffer)
            .map_err(|error| format!("failed to read session spool: {error}"))?;
        if length == 0 {
            return Ok(copied);
        }
        writer
            .write_all(&buffer[..length])
            .map_err(|error| format!("failed to write session block payload: {error}"))?;
        copied = copied
            .checked_add(length as u64)
            .ok_or_else(|| "copied session size exceeds u64 range".to_string())?;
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

#[cfg(test)]
pub(crate) fn utc_path_parts_for_test(
    unix_millis: i64,
) -> Result<(i32, u32, u32, u32, u32, u32), String> {
    utc_path_parts_from_millis(unix_millis)
}

pub(crate) fn benchmark_session_acceptance(iterations: usize) -> Result<u128, String> {
    let root = std::env::temp_dir().join(format!("tinyanalytics_acceptance_bench_{}", std::process::id()));
    let runtime = StorageRuntime::open(root.clone())?;
    let mut journal = runtime.handle().create_journal(SESSION_BUFFER_CAPACITY);
    let mut event = Vec::with_capacity(140);
    encode_long(1_700_000_000_000, &mut event);
    encode_long(3, &mut event);
    encode_long(120, &mut event);
    event.extend(std::iter::repeat_n(b'x', 120));
    encode_long(0, &mut event);
    let batch = 1_500usize;
    let mut measured = 0u128;
    let mut completed = 0usize;
    while completed < iterations {
        journal.reset(benchmark_id(completed / batch + 1), 1_700_000_000_000)?;
        let this_batch = batch.min(iterations - completed);
        let started = std::time::Instant::now();
        for _ in 0..this_batch { journal.append_event(&event)?; }
        measured += started.elapsed().as_nanos();
        journal.abandon();
        completed += this_batch;
    }
    drop(runtime);
    std::fs::remove_dir_all(root).map_err(|error| error.to_string())?;
    Ok(measured)
}

pub(crate) fn benchmark_spill(iterations: usize) -> Result<u128, String> {
    let root = std::env::temp_dir().join(format!("tinyanalytics_spill_bench_{}", std::process::id()));
    let runtime = StorageRuntime::open(root.clone())?;
    let mut journal = runtime.handle().create_journal(SESSION_BUFFER_CAPACITY);
    let mut crossing = Vec::with_capacity(512);
    encode_long(0, &mut crossing);
    encode_long(3, &mut crossing);
    encode_long(507, &mut crossing);
    crossing.extend(std::iter::repeat_n(b'x', 507));
    encode_long(0, &mut crossing);
    debug_assert_eq!(crossing.len(), 512);
    let mut measured = 0u128;
    for index in 0..iterations {
        journal.reset(benchmark_id(index + 1), 1_700_000_000_000)?;
        journal.buffer.resize(SESSION_BUFFER_CAPACITY - 1, 0x33);
        let started = std::time::Instant::now();
        journal.append_event(&crossing)?;
        measured += started.elapsed().as_nanos();
        journal.abandon();
    }
    drop(runtime);
    std::fs::remove_dir_all(root).map_err(|error| error.to_string())?;
    Ok(measured)
}

fn benchmark_id(value: usize) -> Id128 {
    let mut bytes = [0u8; 16];
    bytes[8..].copy_from_slice(&(value as u64).to_be_bytes());
    Id128::from_bytes(bytes).expect("benchmark id is nonzero")
}
