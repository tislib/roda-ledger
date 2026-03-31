use crate::entities::{
    SegmentHeader, SegmentSealed, WalEntry, WalEntryKind, WAL_MAGIC, WAL_VERSION,
};
use crate::pipeline_mode::PipelineMode;
use crossbeam_queue::ArrayQueue;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub struct Wal {
    inbound: Arc<ArrayQueue<WalEntry>>,
    outbound: Arc<ArrayQueue<WalEntry>>,
    file_path: Option<PathBuf>,
    last_processed_transaction_id: Arc<AtomicU64>,
    in_memory: bool,
    running: Arc<AtomicBool>,
    pipeline_mode: PipelineMode,
    segment_size_bytes: u64,
}

pub struct WalRunner {
    inbound: Arc<ArrayQueue<WalEntry>>,
    outbound: Arc<ArrayQueue<WalEntry>>,
    file: Option<File>,
    file_path: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    buffer: Vec<WalEntry>,
    write_buffer: Vec<u8>,
    last_retry: Option<Instant>,
    last_processed_transaction_id: Arc<AtomicU64>,
    current_offset: u64,
    pending_entries: u8,
    running: Arc<AtomicBool>,
    pipeline_mode: PipelineMode,
    // Segmentation state
    segment_id: u32,
    segment_size_bytes: u64,
    running_crc: u32,
    record_count: u64,
    first_tx_id_in_segment: u64,
    last_committed_tx_id: u64,
}

impl Wal {
    pub fn new(
        inbound: Arc<ArrayQueue<WalEntry>>,
        outbound: Arc<ArrayQueue<WalEntry>>,
        ledger_folder: Option<&str>,
        in_memory: bool,
        running: Arc<AtomicBool>,
        pipeline_mode: PipelineMode,
        segment_size_mb: u64,
    ) -> Self {
        let file_path = if in_memory {
            None
        } else {
            let folder = ledger_folder.unwrap_or("data");
            let path = Path::new(folder);
            if !path.exists() {
                let _ = std::fs::create_dir_all(path);
            }
            Some(path.join("wal.bin"))
        };

        Self {
            inbound,
            outbound,
            file_path,
            last_processed_transaction_id: Arc::new(Default::default()),
            in_memory,
            running,
            pipeline_mode,
            segment_size_bytes: segment_size_mb * 1024 * 1024,
        }
    }

    pub fn last_processed_transaction_id(&self) -> u64 {
        self.last_processed_transaction_id
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn get_records(&self, offset: u64) -> Vec<WalEntry> {
        if self.in_memory || self.file_path.is_none() {
            return Vec::new();
        }

        let mut file = match File::open(self.file_path.as_ref().unwrap()) {
            Ok(f) => f,
            Err(_) => return Vec::new(),
        };

        if file.seek(SeekFrom::Start(offset)).is_err() {
            return Vec::new();
        }

        let mut reader = std::io::BufReader::with_capacity(128 * 1024, file);
        let mut records = Vec::new();

        loop {
            let (kind, size) = {
                let buffer = match reader.fill_buf() {
                    Ok(b) => {
                        if b.is_empty() {
                            break;
                        }
                        b
                    }
                    Err(_) => break,
                };

                let kind = buffer[0];
                let size = match kind {
                    k if k == WalEntryKind::TxMetadata as u8 => 32,
                    k if k == WalEntryKind::TxEntry as u8 => 32,
                    k if k == WalEntryKind::SegmentHeader as u8 => 32,
                    k if k == WalEntryKind::SegmentSealed as u8 => 32,
                    _ => break,
                };

                if buffer.len() < 1 + size {
                    (kind, Some(size))
                } else {
                    let record_data = &buffer[1..1 + size];
                    let entry = decode_record(kind, record_data);
                    if let Some(e) = entry {
                        records.push(e);
                    } else {
                        break;
                    }
                    reader.consume(1 + size);
                    continue;
                }
            };

            if let Some(size) = size {
                let mut full_record = vec![0u8; 1 + size];
                if reader.read_exact(&mut full_record).is_err() {
                    break;
                }
                let record_data = &full_record[1..];
                if let Some(e) = decode_record(kind, record_data) {
                    records.push(e);
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        records
    }

    pub fn set_last_processed_transaction_id(&self, last_id: u64) {
        self.last_processed_transaction_id
            .store(last_id, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn start(&self) -> JoinHandle<()> {
        let mut runner = self.create_runner();
        let in_memory = self.in_memory;
        std::thread::Builder::new()
            .name("wal".to_string())
            .spawn(move || {
                if in_memory {
                    runner.run_in_memory();
                } else {
                    runner.run();
                }
            })
            .unwrap()
    }

    fn create_runner(&self) -> WalRunner {
        let mut current_offset = 0;

        let data_dir = self
            .file_path
            .as_ref()
            .and_then(|p| p.parent().map(|p| p.to_path_buf()));

        let segment_id = data_dir
            .as_deref()
            .map(next_segment_id)
            .unwrap_or(1);

        let file = if self.in_memory {
            None
        } else {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.file_path.as_ref().unwrap())
                .ok();

            if let Some(ref f) = file {
                current_offset = f.metadata().map(|m| m.len()).unwrap_or(0);
            }
            file
        };

        let buffer_capacity = (128 * 1024) / std::mem::size_of::<WalEntry>();

        WalRunner {
            inbound: self.inbound.clone(),
            outbound: self.outbound.clone(),
            file,
            file_path: self.file_path.clone(),
            data_dir,
            buffer: Vec::with_capacity(buffer_capacity.max(1)),
            write_buffer: Vec::with_capacity(buffer_capacity.max(1) * 33),
            last_retry: None,
            last_processed_transaction_id: self.last_processed_transaction_id.clone(),
            current_offset,
            pending_entries: 0,
            running: self.running.clone(),
            pipeline_mode: self.pipeline_mode,
            segment_id,
            segment_size_bytes: self.segment_size_bytes,
            running_crc: 0,
            record_count: 0,
            first_tx_id_in_segment: 0,
            last_committed_tx_id: 0,
        }
    }
}

fn decode_record(kind: u8, data: &[u8]) -> Option<WalEntry> {
    if kind == WalEntryKind::TxMetadata as u8 {
        Some(WalEntry::Metadata(bytemuck::pod_read_unaligned(data)))
    } else if kind == WalEntryKind::TxEntry as u8 {
        Some(WalEntry::Entry(bytemuck::pod_read_unaligned(data)))
    } else if kind == WalEntryKind::SegmentHeader as u8 {
        Some(WalEntry::SegmentHeader(bytemuck::pod_read_unaligned(data)))
    } else if kind == WalEntryKind::SegmentSealed as u8 {
        Some(WalEntry::SegmentSealed(bytemuck::pod_read_unaligned(data)))
    } else {
        None
    }
}

/// Scans data_dir for sealed `wal_NNNNNN.bin` files and returns the next segment id.
fn next_segment_id(data_dir: &Path) -> u32 {
    let mut max_id: u32 = 0;
    if let Ok(entries) = std::fs::read_dir(data_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(id) = parse_sealed_segment_id(&name) {
                if id > max_id {
                    max_id = id;
                }
            }
        }
    }
    max_id + 1
}

/// Parses `wal_NNNNNN.bin` → Some(NNNNNN), anything else → None.
fn parse_sealed_segment_id(name: &str) -> Option<u32> {
    let name = name.strip_prefix("wal_")?.strip_suffix(".bin")?;
    if name.len() == 6 && name.chars().all(|c| c.is_ascii_digit()) {
        name.parse().ok()
    } else {
        None
    }
}

impl WalRunner {
    pub fn run(&mut self) {
        // Try to open file if not open
        if self.file.is_none() {
            if let Ok(file) = OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.file_path.as_ref().unwrap())
            {
                self.current_offset = file.metadata().map(|m| m.len()).unwrap_or(0);
                self.file = Some(file);
            } else {
                self.last_retry = Some(Instant::now());
                return;
            }
        }

        // Write SegmentHeader if this is a fresh file (new or truncated segment)
        if self.current_offset == 0 {
            self.write_segment_header();
        }

        let mut retry_count = 0;
        while self.running.load(Ordering::Relaxed) {
            if self
                .last_retry
                .is_some_and(|last| Instant::now().duration_since(last) < Duration::from_secs(1))
            {
                self.pipeline_mode.wait_strategy(retry_count);
                retry_count += 1;
                continue;
            }

            if self.buffer.is_empty() {
                let count = self.inbound.len().min(self.buffer.capacity());
                if count == 0 {
                    self.pipeline_mode.wait_strategy(retry_count);
                    retry_count += 1;
                    continue;
                }
                for _ in 0..count {
                    if let Some(tx) = self.inbound.pop() {
                        self.buffer.push(tx);
                    }
                }
            }

            if self.buffer.is_empty() {
                self.pipeline_mode.wait_strategy(retry_count);
                retry_count += 1;
                continue;
            }

            retry_count = 0;

            // Serialize entries to write_buffer
            self.write_buffer.clear();
            let batch_record_count = self.buffer.len() as u64;
            for entry in &self.buffer {
                self.write_buffer.push(entry.kind() as u8);
                match entry {
                    WalEntry::Metadata(m) => {
                        self.write_buffer.extend_from_slice(bytemuck::bytes_of(m))
                    }
                    WalEntry::Entry(e) => {
                        self.write_buffer.extend_from_slice(bytemuck::bytes_of(e))
                    }
                    WalEntry::SegmentHeader(h) => {
                        self.write_buffer.extend_from_slice(bytemuck::bytes_of(h))
                    }
                    WalEntry::SegmentSealed(s) => {
                        self.write_buffer.extend_from_slice(bytemuck::bytes_of(s))
                    }
                }
            }

            let success = if let Some(ref mut file) = self.file {
                match file.write_all(&self.write_buffer) {
                    Ok(_) => file.flush().is_ok(),
                    Err(_) => false,
                }
            } else {
                false
            };

            if success {
                self.last_retry = None;

                // Update running CRC and offset
                self.running_crc =
                    crc32c::crc32c_append(self.running_crc, &self.write_buffer);
                self.current_offset += self.write_buffer.len() as u64;
                self.record_count += batch_record_count;

                let mut local_last_id =
                    self.last_processed_transaction_id.load(Ordering::Relaxed);

                for tx in self.buffer.drain(..) {
                    let tx_id = tx.tx_id();
                    match tx {
                        WalEntry::Metadata(m) => {
                            self.pending_entries = m.entry_count;
                            if self.first_tx_id_in_segment == 0 {
                                self.first_tx_id_in_segment = m.tx_id;
                            }
                        }
                        WalEntry::Entry(_) => {
                            if self.pending_entries > 0 {
                                self.pending_entries -= 1;
                            }
                        }
                        WalEntry::SegmentHeader(_) | WalEntry::SegmentSealed(_) => {}
                    }

                    if self.pending_entries == 0 && tx_id != 0 {
                        local_last_id = tx_id;
                        self.last_committed_tx_id = tx_id;
                    }

                    let mut tx = tx;
                    loop {
                        match self.outbound.push(tx) {
                            Ok(_) => break,
                            Err(returned_tx) => {
                                tx = returned_tx;
                                if !self.running.load(Ordering::Relaxed) {
                                    self.last_processed_transaction_id
                                        .store(local_last_id, Ordering::Relaxed);
                                    return;
                                }
                                std::thread::yield_now();
                            }
                        }
                    }
                }
                self.last_processed_transaction_id
                    .store(local_last_id, Ordering::Relaxed);

                // Rotate segment if size threshold reached
                if self.current_offset >= self.segment_size_bytes {
                    self.seal_and_rotate();
                }
            } else {
                self.last_retry = Some(Instant::now());
            }
        }
    }

    /// Writes the SegmentHeader for the current (fresh) segment to the file.
    fn write_segment_header(&mut self) {
        let header = SegmentHeader {
            magic: WAL_MAGIC,
            segment_id: self.segment_id,
            first_tx_id: 0, // will be populated in first_tx_id_in_segment later
            version: WAL_VERSION,
            _pad: [0; 15],
        };
        let mut bytes = Vec::with_capacity(33);
        bytes.push(WalEntryKind::SegmentHeader as u8);
        bytes.extend_from_slice(bytemuck::bytes_of(&header));

        if let Some(ref mut file) = self.file {
            if file.write_all(&bytes).is_ok() {
                let _ = file.flush();
                self.running_crc = crc32c::crc32c_append(self.running_crc, &bytes);
                self.current_offset += bytes.len() as u64;
                self.record_count = 1;
            }
        }
    }

    /// Seals the current segment and starts a fresh one.
    fn seal_and_rotate(&mut self) {
        let data_dir = match self.data_dir.as_ref() {
            Some(d) => d.clone(),
            None => return,
        };

        // Build and write the SegmentSealed record
        let sealed = SegmentSealed {
            segment_id: self.segment_id,
            _pad0: [0; 4],
            last_tx_id: self.last_committed_tx_id,
            record_count: self.record_count + 1, // +1 for the sealed record itself
            file_crc32c: self.running_crc,
            _pad: [0; 4],
        };
        let mut sealed_bytes = Vec::with_capacity(33);
        sealed_bytes.push(WalEntryKind::SegmentSealed as u8);
        sealed_bytes.extend_from_slice(bytemuck::bytes_of(&sealed));

        let file_size_after_sealed;
        let sidecar_crc;

        if let Some(ref mut file) = self.file {
            if file.write_all(&sealed_bytes).is_err() {
                return;
            }
            let _ = file.flush();

            // CRC now covers the full sealed file including the SegmentSealed record
            self.running_crc = crc32c::crc32c_append(self.running_crc, &sealed_bytes);
            self.current_offset += sealed_bytes.len() as u64;
            file_size_after_sealed = self.current_offset;
            sidecar_crc = self.running_crc;

            // fsync the segment file
            let _ = file.sync_all();
        } else {
            return;
        }

        // Write .crc sidecar: [crc32c: 4][size: 8][magic: 4] = 16 bytes
        let crc_path = data_dir.join("wal.crc");
        let mut sidecar = Vec::with_capacity(16);
        sidecar.extend_from_slice(&sidecar_crc.to_le_bytes());
        sidecar.extend_from_slice(&file_size_after_sealed.to_le_bytes());
        sidecar.extend_from_slice(&WAL_MAGIC.to_le_bytes());

        let crc_write_ok = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&crc_path)
            .and_then(|mut f| {
                f.write_all(&sidecar)?;
                f.sync_all()
            })
            .is_ok();

        if !crc_write_ok {
            return;
        }

        // Rename wal.bin → wal_NNNNNN.bin and wal.crc → wal_NNNNNN.crc
        let sealed_name = format!("wal_{:06}.bin", self.segment_id);
        let sealed_crc_name = format!("wal_{:06}.crc", self.segment_id);
        let wal_path = data_dir.join("wal.bin");
        let sealed_path = data_dir.join(&sealed_name);
        let sealed_crc_path = data_dir.join(&sealed_crc_name);

        if std::fs::rename(&wal_path, &sealed_path).is_err() {
            return;
        }
        let _ = std::fs::rename(&crc_path, &sealed_crc_path);

        // Push SegmentSealed to outbound so downstream stages see the seal event
        let sealed_entry = WalEntry::SegmentSealed(sealed);
        let mut entry = sealed_entry;
        loop {
            match self.outbound.push(entry) {
                Ok(_) => break,
                Err(returned) => {
                    entry = returned;
                    if !self.running.load(Ordering::Relaxed) {
                        return;
                    }
                    std::thread::yield_now();
                }
            }
        }

        // Advance segment id and open fresh wal.bin
        self.segment_id += 1;
        self.current_offset = 0;
        self.running_crc = 0;
        self.record_count = 0;
        self.first_tx_id_in_segment = 0;

        let new_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)
            .ok();

        self.file = new_file;

        // Write header for the new segment
        self.write_segment_header();
    }

    pub fn run_in_memory(&mut self) {
        let mut retry_count = 0;
        while self.running.load(Ordering::Relaxed) {
            if let Some(tx) = self.inbound.pop() {
                retry_count = 0;
                let tx_id = tx.tx_id();
                match tx {
                    WalEntry::Metadata(m) => self.pending_entries = m.entry_count,
                    WalEntry::Entry(_) => {
                        if self.pending_entries > 0 {
                            self.pending_entries -= 1;
                        }
                    }
                    WalEntry::SegmentHeader(_) | WalEntry::SegmentSealed(_) => {}
                }

                let mut tx = tx;
                loop {
                    match self.outbound.push(tx) {
                        Ok(_) => break,
                        Err(returned_tx) => {
                            tx = returned_tx;
                            if !self.running.load(Ordering::Relaxed) {
                                if self.pending_entries == 0 && tx_id != 0 {
                                    self.last_processed_transaction_id
                                        .store(tx_id, Ordering::Relaxed);
                                }
                                return;
                            }
                            std::thread::yield_now();
                        }
                    }
                }
                if self.pending_entries == 0 && tx_id != 0 {
                    self.last_processed_transaction_id
                        .store(tx_id, Ordering::Relaxed);
                }
            } else {
                self.pipeline_mode.wait_strategy(retry_count);
                retry_count += 1;
            }
        }
    }
}
