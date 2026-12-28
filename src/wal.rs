use bytes::{Buf, BufMut};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;

const WAL_FILE_PREFIX: &str = "wal-";
const WAL_FILE_EXT: &str = ".log";
const MAX_SEGMENT_SIZE: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

impl From<&Op> for u8 {
    fn from(val: &Op) -> Self {
        match val {
            Op::Put(_, _) => 0,
            Op::Delete(_) => 1,
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq)]
#[non_exhaustive]
enum WalVersion {
    V1 = 1,
    V2 = 2,
}

impl From<WalVersion> for u8 {
    fn from(value: WalVersion) -> Self {
        match value {
            WalVersion::V1 => 1,
            WalVersion::V2 => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct WalEntry {
    version: WalVersion,
    crc: u32,
    op: Op,
}

#[derive(Debug, Clone)]
pub(crate) struct WalWriter {
    current_segment: Arc<usize>,
    file: Arc<Mutex<WalFile<BufWriter<File>>>>,
    max_segment_size: usize,
    wal_dir: PathBuf,
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum WalError {
    #[error("Failed to initalize WAL")]
    InitFailed,
    #[error("Unable to write WAL entry: {0}")]
    WriteFailure(#[from] std::io::Error),
    #[error("Unsupported WAL entry version {0}")]
    UnsupportedVersion(u8),
    #[error("WAL file is unusable after a corrupted write")]
    Corrupted,
    #[error("Unable to sync WAL dir: {0}")]
    DirSyncFailure(std::io::Error),
}

#[derive(Debug)]
struct WalFile<W: Write> {
    out: W,
    failed: bool,
}

impl<W: Write> WalFile<W> {
    fn new(out: W) -> Self {
        Self { out, failed: false }
    }

    fn append(&mut self, op: &Op) -> Result<usize, WalError> {
        if self.failed {
            return Err(WalError::Corrupted);
        }
        write_entry(&mut self.out, op).inspect_err(|_| self.failed = true)
    }
}

impl WalWriter {
    pub(crate) fn open(path: &PathBuf) -> Result<Self, WalError> {
        let segment_no = 1;
        let segment_path =
            PathBuf::from(path).join(format!("{WAL_FILE_PREFIX}{:0>5}{WAL_FILE_EXT}", segment_no));

        if let Ok(wal_file) = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(&segment_path)
        {
            if let Err(e) = File::open(path).and_then(|d| d.sync_all()) {
                let _ = std::fs::remove_file(&segment_path);
                return Err(WalError::DirSyncFailure(e));
            };
            Ok(Self {
                current_segment: Arc::new(segment_no),
                file: Arc::new(Mutex::new(WalFile::new(BufWriter::new(wal_file)))),
                max_segment_size: MAX_SEGMENT_SIZE,
                wal_dir: path.to_path_buf(),
            })
        } else {
            eprintln!(
                "Attempted to create WAL file that already exists in path: {:?}",
                segment_path
            );
            Err(WalError::InitFailed)
        }
    }

    pub(crate) fn write(&self, op: &Op) -> Result<usize, WalError> {
        self.file.lock().unwrap().append(op)
    }

    pub(crate) fn flush(&self) -> Result<(), WalError> {
        let mut file = self.file.lock().unwrap();
        if file.failed {
            return Err(WalError::Corrupted);
        }

        let result = file
            .out
            .flush()
            .and_then(|_| file.out.get_ref().sync_data());

        if result.is_err() {
            file.failed = true;
        }

        Ok(result?)
    }
}

fn write_entry<W: Write>(out: &mut W, op: &Op) -> Result<usize, WalError> {
    let mut hasher = crc32fast::Hasher::new();
    match op {
        Op::Put(k, v) => {
            hasher.update(&[op.into()]);
            hasher.update(k);
            hasher.update(v);
        }
        Op::Delete(k) => {
            hasher.update(&[op.into()]);
            hasher.update(k);
        }
    };

    let buf = encode(WalVersion::V2, hasher.finalize(), op);
    out.write_all(&buf)?;
    Ok(buf.len())
}

/// Recover all operations from a WAL directory.
///
/// Stops at a checksum mismatch or an incomplete entry which is possible around crashes.
pub(crate) fn read_ops(wal_dir: &Path) -> Result<Vec<Op>, WalError> {
    let path = wal_dir.join(format!("{WAL_FILE_PREFIX}{:0>5}{WAL_FILE_EXT}", 1));
    match std::fs::read(&path) {
        Ok(data) => decode_ops(&data),
        Err(_) => Ok(vec![]),
    }
}

fn decode_ops(data: &[u8]) -> Result<Vec<Op>, WalError> {
    let mut ops = Vec::new();
    let mut buf: &[u8] = data;

    while buf.remaining() >= 6 {
        let version = buf.get_u8();
        if version != u8::from(WalVersion::V2) {
            return Err(WalError::UnsupportedVersion(version));
        }

        let stored_crc = buf.get_u32_le();
        let op_type = buf.get_u8();

        let op = match op_type {
            0 => {
                if buf.remaining() < 2 {
                    break;
                }
                let key_len = buf.get_u16_le() as usize;
                if buf.remaining() < key_len + 4 {
                    break;
                }
                let key = buf[..key_len].to_vec();
                buf.advance(key_len);
                let val_len = buf.get_u32_le() as usize;
                if buf.remaining() < val_len {
                    break;
                }
                let val = buf[..val_len].to_vec();
                buf.advance(val_len);

                let mut hasher = crc32fast::Hasher::new();
                hasher.update(&[op_type]);
                hasher.update(&key);
                hasher.update(&val);
                if hasher.finalize() != stored_crc {
                    break;
                }
                Op::Put(key, val)
            }
            1 => {
                if buf.remaining() < 2 {
                    break;
                }
                let key_len = buf.get_u16_le() as usize;
                if buf.remaining() < key_len {
                    break;
                }
                let key = buf[..key_len].to_vec();
                buf.advance(key_len);

                let mut hasher = crc32fast::Hasher::new();
                hasher.update(&[op_type]);
                hasher.update(&key);
                if hasher.finalize() != stored_crc {
                    break;
                }
                Op::Delete(key)
            }
            _ => break,
        };

        ops.push(op);
    }

    Ok(ops)
}

fn encode(version: WalVersion, crc: u32, op: &Op) -> Vec<u8> {
    let mut buf: Vec<u8> = vec![];

    buf.put_u8(version.into());
    buf.put_u32_le(crc);
    buf.put_u8(op.into());

    match op {
        Op::Put(k, v) => {
            let key_len = k.len();
            buf.put_u16_le(key_len as u16);
            buf.put(k as &[u8]);

            let val_len = v.len();
            buf.put_u32_le(val_len as u32);
            buf.put(v as &[u8]);
        }
        Op::Delete(k) => {
            let key_len = k.len();
            buf.put_u16_le(key_len as u16);
            buf.put(k as &[u8]);
        }
    }

    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Buf;
    use bytes::Bytes;
    use pretty_assertions::assert_eq;
    use temp_dir::TempDir;

    #[test]
    fn wal_writer_open_creates_wal_file() {
        let tempdir = TempDir::new().unwrap();
        let path = tempdir.path();

        let wal_writer = WalWriter::open(&path.to_path_buf());
        assert!(wal_writer.is_ok());

        let expected_path = PathBuf::from(path).join("wal-00001.log");
        let result = std::fs::exists(wal_writer.unwrap().wal_dir);
        assert!(result.is_ok());
        assert!(result.unwrap());

        let wal_exists = std::fs::exists(expected_path);
        assert!(wal_exists.is_ok());
        assert!(wal_exists.unwrap());
    }

    #[test]
    fn wal_writer_writes_op_log() -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = TempDir::new().unwrap();
        let path = tempdir.path();

        let writer = WalWriter::open(&path.to_path_buf())?;
        let wal_path = PathBuf::from(path).join("wal-00001.log");

        let key = Bytes::from("100");
        let value = Bytes::from("1234");
        let op_one = Op::Put(key.to_vec(), value.to_vec());
        let op_two = Op::Delete(key.to_vec());

        writer.write(&op_one)?;
        writer.write(&op_two)?;
        writer.flush()?;

        let contents = std::fs::read(wal_path).unwrap();
        assert!(!contents.is_empty());

        let mut buf: &[u8] = contents.as_ref();
        assert_eq!(u8::from(WalVersion::V2), buf.get_u8());

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&[(&op_one).into()]);
        hasher.update(&key);
        hasher.update(&value);
        let expected_crc = hasher.finalize();
        assert_eq!(expected_crc, buf.get_u32_le());

        assert_eq!(u8::from(&op_one), buf.get_u8());

        let key_len = buf.get_u16_le() as usize;
        assert_eq!(key, &buf[..key_len]);
        buf.advance(key_len);

        let value_len = buf.get_u32_le() as usize;
        assert_eq!(value, &buf[..value_len]);
        buf.advance(value_len);

        assert_eq!(u8::from(WalVersion::V2), buf.get_u8());

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&[(&op_two).into()]);
        hasher.update(&key);
        let expected_crc = hasher.finalize();
        assert_eq!(expected_crc, buf.get_u32_le());

        assert_eq!(u8::from(&op_two), buf.get_u8());

        let key_len = buf.get_u16_le() as usize;
        assert_eq!(key, &buf[..key_len]);
        buf.advance(key_len);

        assert!(buf.is_empty());
        Ok(())
    }

    #[test]
    fn read_ops_roundtrips_put_and_delete() -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = TempDir::new().unwrap();
        let path = tempdir.path().to_path_buf();

        let writer = WalWriter::open(&path)?;
        writer.write(&Op::Put(b"hello".to_vec(), b"world".to_vec()))?;
        writer.write(&Op::Delete(b"hello".to_vec()))?;
        writer.write(&Op::Put(b"foo".to_vec(), b"bar".to_vec()))?;
        writer.flush()?;

        let ops = read_ops(&path)?;
        assert_eq!(ops.len(), 3);
        assert_eq!(ops[0], Op::Put(b"hello".to_vec(), b"world".to_vec()));
        assert_eq!(ops[1], Op::Delete(b"hello".to_vec()));
        assert_eq!(ops[2], Op::Put(b"foo".to_vec(), b"bar".to_vec()));
        Ok(())
    }

    #[test]
    fn read_ops_stops_at_truncated_entry() -> Result<(), Box<dyn std::error::Error>> {
        let tempdir = TempDir::new().unwrap();
        let path = tempdir.path().to_path_buf();

        let writer = WalWriter::open(&path)?;
        writer.write(&Op::Put(b"a".to_vec(), b"1".to_vec()))?;
        writer.write(&Op::Put(b"b".to_vec(), b"2".to_vec()))?;
        writer.flush()?;

        // Truncate the file mid-second-entry to simulate a crash during write.
        let seg = path.join("wal-00001.log");
        let full_len = std::fs::metadata(&seg)?.len();
        let file = std::fs::OpenOptions::new().write(true).open(&seg)?;
        file.set_len(full_len - 3)?;

        let ops = read_ops(&path)?;
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0], Op::Put(b"a".to_vec(), b"1".to_vec()));
        Ok(())
    }

    #[test]
    fn reject_v1_entries() {
        let mut out = Vec::new();
        write_entry(&mut out, &Op::Delete(b"key".to_vec())).unwrap();
        out[0] = 1;

        assert!(matches!(
            decode_ops(&out),
            Err(WalError::UnsupportedVersion(1))
        ));
    }
}
