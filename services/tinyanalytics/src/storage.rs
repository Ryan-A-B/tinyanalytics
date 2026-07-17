use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub(crate) const SESSION_BUFFER_CAPACITY: usize = 256 * 1024;
const MANIFEST_CHANNEL_CAPACITY: usize = 8;
const MANIFEST_FILE_NAME: &str = "manifest.jsonl";
const LOCK_FILE_NAME: &str = ".tinyanalytics.lock";

#[derive(Clone)]
pub(crate) struct StorageHandle {
    root: Arc<PathBuf>,
    manifest_sender: mpsc::Sender<ManifestCommand>,
}

pub(crate) struct StorageRuntime {
    handle: StorageHandle,
    manifest_task: Option<JoinHandle<Result<(), String>>>,
    lock_file: Option<File>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ManifestEntry {
    pub(crate) schema_version: u8,
    pub(crate) session_id: u64,
    pub(crate) relative_path: String,
    pub(crate) started_at: i64,
    pub(crate) ended_at: i64,
    pub(crate) byte_length: u64,
}

enum ManifestCommand {
    Publish {
        entry: ManifestEntry,
        respond_to: oneshot::Sender<Result<(), String>>,
    },
    Shutdown {
        respond_to: oneshot::Sender<()>,
    },
}

pub(crate) struct SessionJournal {
    root: Arc<PathBuf>,
    relative_path: String,
    absolute_path: PathBuf,
    file: Option<File>,
    buffer: Vec<u8>,
    byte_length: u64,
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

        let manifest_path = root.join(MANIFEST_FILE_NAME);
        let mut manifest_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&manifest_path)
            .map_err(|error| format!("failed to open manifest {}: {error}", manifest_path.display()))?;
        truncate_incomplete_manifest_tail(&mut manifest_file)?;

        let (manifest_sender, manifest_receiver) = mpsc::channel(MANIFEST_CHANNEL_CAPACITY);
        let manifest_task = tokio::spawn(run_manifest_writer(manifest_file, manifest_receiver));
        let handle = StorageHandle {
            root: Arc::new(root),
            manifest_sender,
        };

        Ok(Self {
            handle,
            manifest_task: Some(manifest_task),
            lock_file: Some(lock_file),
        })
    }

    pub(crate) fn handle(&self) -> StorageHandle {
        self.handle.clone()
    }

    pub(crate) async fn shutdown(&mut self) -> Result<(), String> {
        let (respond_sender, respond_receiver) = oneshot::channel();
        self.handle
            .manifest_sender
            .send(ManifestCommand::Shutdown {
                respond_to: respond_sender,
            })
            .await
            .map_err(|_| "manifest writer is not available during shutdown".to_string())?;
        let _ = respond_receiver.await;

        if let Some(task) = self.manifest_task.take() {
            task.await
                .map_err(|error| format!("manifest task failed: {error}"))??;
        }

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
        let (year, month, day) = utc_date_from_millis(started_at_millis)?;
        let relative_path = format!("sessions/{year:04}/{month:02}/{day:02}/{session_id}.jsonl");
        let absolute_path = self.root.join(&relative_path);

        Ok(SessionJournal {
            root: self.root.clone(),
            relative_path,
            absolute_path,
            file: None,
            buffer: Vec::with_capacity(SESSION_BUFFER_CAPACITY),
            byte_length: 0,
        })
    }

    pub(crate) async fn publish(&self, entry: ManifestEntry) -> Result<(), String> {
        let (respond_sender, respond_receiver) = oneshot::channel();
        self.manifest_sender
            .send(ManifestCommand::Publish {
                entry,
                respond_to: respond_sender,
            })
            .await
            .map_err(|_| "manifest writer is not available".to_string())?;
        respond_receiver
            .await
            .map_err(|_| "manifest writer dropped publication response".to_string())?
    }
}

impl SessionJournal {
    pub(crate) fn append_record<T: Serialize>(&mut self, record: &T) -> Result<(), String> {
        serde_json::to_writer(&mut *self, record)
            .map_err(|error| format!("failed to serialize session record: {error}"))?;
        self.write_all(b"\n")
            .map_err(|error| format!("failed to terminate session record: {error}"))
    }

    pub(crate) fn finish(mut self) -> Result<(String, u64), String> {
        self.spill()
            .map_err(|error| format!("failed to write final session bytes: {error}"))?;
        self.file.take();
        Ok((self.relative_path, self.byte_length))
    }

    fn ensure_file(&mut self) -> std::io::Result<&mut File> {
        if self.file.is_none() {
            let parent = self
                .absolute_path
                .parent()
                .unwrap_or_else(|| self.root.as_path());
            std::fs::create_dir_all(parent)?;
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&self.absolute_path)?;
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
            self.byte_length = self.byte_length.saturating_add(copy_length as u64);
            bytes = &bytes[copy_length..];
        }
        Ok(original_length)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn run_manifest_writer(
    mut manifest_file: File,
    mut receiver: mpsc::Receiver<ManifestCommand>,
) -> Result<(), String> {
    while let Some(command) = receiver.recv().await {
        match command {
            ManifestCommand::Publish { entry, respond_to } => {
                let result = append_manifest_entry(&mut manifest_file, &entry);
                let failed = result.is_err();
                let _ = respond_to.send(result);
                if failed {
                    return Err("manifest writer stopped after an append failure".to_string());
                }
            }
            ManifestCommand::Shutdown { respond_to } => {
                receiver.close();
                while let Some(ManifestCommand::Publish { entry, respond_to }) = receiver.recv().await {
                    let result = append_manifest_entry(&mut manifest_file, &entry);
                    let failed = result.is_err();
                    let _ = respond_to.send(result);
                    if failed {
                        return Err("manifest writer stopped after an append failure".to_string());
                    }
                }
                let _ = respond_to.send(());
                break;
            }
        }
    }
    Ok(())
}

fn append_manifest_entry(file: &mut File, entry: &ManifestEntry) -> Result<(), String> {
    serde_json::to_writer(&mut *file, entry)
        .map_err(|error| format!("failed to serialize manifest entry: {error}"))?;
    file.write_all(b"\n")
        .map_err(|error| format!("failed to terminate manifest entry: {error}"))
}

fn truncate_incomplete_manifest_tail(file: &mut File) -> Result<(), String> {
    let length = file
        .metadata()
        .map_err(|error| format!("failed to inspect manifest: {error}"))?
        .len();
    if length == 0 {
        return Ok(());
    }

    file.seek(SeekFrom::End(-1))
        .map_err(|error| format!("failed to seek manifest tail: {error}"))?;
    let mut last_byte = [0u8; 1];
    file.read_exact(&mut last_byte)
        .map_err(|error| format!("failed to read manifest tail: {error}"))?;
    if last_byte[0] == b'\n' {
        return Ok(());
    }

    let mut search_end = length;
    let mut buffer = [0u8; 4096];
    let truncate_at = loop {
        if search_end == 0 {
            break 0;
        }
        let chunk_start = search_end.saturating_sub(buffer.len() as u64);
        let chunk_length = (search_end - chunk_start) as usize;
        file.seek(SeekFrom::Start(chunk_start))
            .map_err(|error| format!("failed to seek manifest recovery chunk: {error}"))?;
        file.read_exact(&mut buffer[..chunk_length])
            .map_err(|error| format!("failed to read manifest recovery chunk: {error}"))?;
        if let Some(index) = buffer[..chunk_length].iter().rposition(|byte| *byte == b'\n') {
            break chunk_start + index as u64 + 1;
        }
        search_end = chunk_start;
    };

    file.set_len(truncate_at)
        .map_err(|error| format!("failed to truncate incomplete manifest entry: {error}"))?;
    file.seek(SeekFrom::End(0))
        .map_err(|error| format!("failed to seek recovered manifest: {error}"))?;
    Ok(())
}

pub(crate) fn now_utc_millis() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_millis(0));
    duration.as_millis().min(i64::MAX as u128) as i64
}

fn utc_date_from_millis(unix_millis: i64) -> Result<(i32, u32, u32), String> {
    if unix_millis < 0 {
        return Err("session start time precedes the Unix epoch".to_string());
    }
    let days_since_epoch = unix_millis / 86_400_000;
    Ok(civil_date_from_days(days_since_epoch))
}

fn civil_date_from_days(days_since_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    (year as i32, month as u32, day as u32)
}

pub(crate) fn remove_stale_unmanifested_files(
    root: &Path,
    minimum_age: Duration,
) -> Result<usize, String> {
    let manifest_paths = read_manifest_paths(&root.join(MANIFEST_FILE_NAME))?;
    let sessions_root = root.join("sessions");
    if !sessions_root.exists() {
        return Ok(0);
    }
    let now = SystemTime::now();
    let mut removed = 0usize;
    visit_jsonl_files(&sessions_root, &mut |path| {
        let relative = path
            .strip_prefix(root)
            .map_err(|error| format!("failed to relativize {}: {error}", path.display()))?
            .to_string_lossy()
            .replace('\\', "/");
        if manifest_paths.contains(&relative) {
            return Ok(());
        }
        let modified = path
            .metadata()
            .and_then(|metadata| metadata.modified())
            .map_err(|error| format!("failed to inspect {}: {error}", path.display()))?;
        let age = now.duration_since(modified).unwrap_or_default();
        if age >= minimum_age {
            std::fs::remove_file(path)
                .map_err(|error| format!("failed to remove {}: {error}", path.display()))?;
            removed = removed.saturating_add(1);
        }
        Ok(())
    })?;
    Ok(removed)
}

fn read_manifest_paths(path: &Path) -> Result<std::collections::HashSet<String>, String> {
    let contents = match std::fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
        Err(error) => return Err(format!("failed to read manifest {}: {error}", path.display())),
    };
    let mut paths = std::collections::HashSet::new();
    for line in contents.split_inclusive('\n') {
        if !line.ends_with('\n') {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(line)
            .map_err(|error| format!("failed to parse manifest entry: {error}"))?;
        if let Some(relative_path) = value.get("relative_path").and_then(|value| value.as_str()) {
            paths.insert(relative_path.to_string());
        }
    }
    Ok(paths)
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
pub(crate) fn repair_manifest_for_test(path: &Path) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)
        .map_err(|error| error.to_string())?;
    truncate_incomplete_manifest_tail(&mut file)
}

#[cfg(test)]
pub(crate) fn utc_date_for_test(unix_millis: i64) -> Result<(i32, u32, u32), String> {
    utc_date_from_millis(unix_millis)
}
