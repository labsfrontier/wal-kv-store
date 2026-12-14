use bytes::{BufMut, Bytes, BytesMut};

use crate::error::{Result, StoreError};

/// Four-byte magic prefix identifying a version-1 `wal-kv-store` record.
pub const WAL_MAGIC: [u8; 4] = *b"WKV1";

/// Fixed binary header size: magic (4) + type (1) + LSN (8) + key len (4) + value len (4).
pub const HEADER_LEN: usize = 4 + 1 + 8 + 4 + 4;

/// Trailing IEEE CRC32 checksum size in bytes.
pub const CRC_LEN: usize = 4;

/// Minimum possible record size on disk (header + CRC32 with empty key/value).
pub const MIN_RECORD_LEN: usize = HEADER_LEN + CRC_LEN;

/// Operation discriminant stored in each WAL frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RecordType {
    /// Insert or overwrite a key-value pair.
    Put = 1,
    /// Delete an existing key.
    Delete = 2,
    /// Clear all entries from the store.
    Clear = 3,
}

impl RecordType {
    /// Parses a raw on-disk record type tag.
    pub fn from_tag(tag: u8, offset: u64) -> Result<Self> {
        match tag {
            1 => Ok(Self::Put),
            2 => Ok(Self::Delete),
            3 => Ok(Self::Clear),
            _ => Err(StoreError::InvalidRecordType { offset, tag }),
        }
    }

    /// Returns the wire tag byte for this record type.
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Decoded WAL record ready to be applied during crash recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub record_type: RecordType,
    pub lsn: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl WalRecord {
    /// Constructs a `Put` record.
    pub fn put(lsn: u64, key: Vec<u8>, value: Vec<u8>) -> Self {
        Self {
            record_type: RecordType::Put,
            lsn,
            key,
            value,
        }
    }

    /// Constructs a `Delete` record.
    pub fn delete(lsn: u64, key: Vec<u8>) -> Self {
        Self {
            record_type: RecordType::Delete,
            lsn,
            key,
            value: Vec::new(),
        }
    }

    /// Constructs a `Clear` record.
    pub fn clear(lsn: u64) -> Self {
        Self {
            record_type: RecordType::Clear,
            lsn,
            key: Vec::new(),
            value: Vec::new(),
        }
    }

    /// Encodes this record into its binary WAL representation.
    pub fn encode(&self) -> Result<Bytes> {
        let mut buf = BytesMut::new();
        let Self {
            record_type,
            lsn,
            key,
            value,
        } = self;
        encode_parts_into(*record_type, *lsn, key, value, &mut buf)?;
        Ok(buf.freeze())
    }
}

/// Outcome of attempting to decode one WAL record at a given byte offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeOutcome {
    /// A complete, CRC32-verified WAL record was decoded.
    Record {
        record: WalRecord,
        next_offset: usize,
    },
    /// An incomplete (torn) record at EOF that can be truncated safely.
    TornTail(usize),
}

/// Appends one framed binary WAL record directly into `dst`.
///
/// Binary layout:
/// `Magic("WKV1": 4B) | Type(1B) | LSN(8B LE) | KeyLen(4B LE) | ValLen(4B LE)`
/// followed by `Key | Val | CRC32(4B LE)`.
pub fn encode_parts_into(
    record_type: RecordType,
    lsn: u64,
    key: &[u8],
    value: &[u8],
    dst: &mut BytesMut,
) -> Result<()> {
    let key_len = u32::try_from(key.len()).map_err(|_| StoreError::KeyTooLarge {
        len: key.len(),
        max: u32::MAX as usize,
    })?;
    let val_len = u32::try_from(value.len()).map_err(|_| StoreError::ValueTooLarge {
        len: value.len(),
        max: u32::MAX as usize,
    })?;

    let frame_len = HEADER_LEN
        .checked_add(key.len())
        .and_then(|n| n.checked_add(value.len()))
        .and_then(|n| n.checked_add(CRC_LEN))
        .ok_or_else(|| StoreError::CorruptHeader {
            offset: 0,
            reason: "encoded frame length overflow".to_string(),
        })?;

    dst.reserve(frame_len);
    let start = dst.len();

    dst.put_slice(&WAL_MAGIC);
    dst.put_u8(record_type.as_u8());
    dst.put_u64_le(lsn);
    dst.put_u32_le(key_len);
    dst.put_u32_le(val_len);
    dst.put_slice(key);
    dst.put_slice(value);

    let checksum = crc32fast::hash(&dst[start..]);
    dst.put_u32_le(checksum);
    Ok(())
}

/// Decodes one WAL record starting at `offset` in `buf`.
///
/// Distinguishes torn tail writes (partial prefix of `"WKV1"`, truncated header, or
/// truncated payload/CRC at EOF) from structural or CRC32 corruption.
pub fn decode_at(
    buf: &[u8],
    offset: usize,
    max_key_bytes: usize,
    max_value_bytes: usize,
) -> Result<DecodeOutcome> {
    let remaining = buf.len().saturating_sub(offset);
    if remaining == 0 {
        return Ok(DecodeOutcome::TornTail(0));
    }

    let offset_u64 = offset as u64;

    if remaining < WAL_MAGIC.len() {
        let tail = &buf[offset..];
        if tail == &WAL_MAGIC[..remaining] {
            return Ok(DecodeOutcome::TornTail(remaining));
        }
        let mut found = [0u8; 4];
        found[..remaining].copy_from_slice(tail);
        return Err(StoreError::InvalidMagic {
            offset: offset_u64,
            found,
        });
    }

    let magic = read_array4(&buf[offset..offset + 4], offset_u64)?;
    if magic != WAL_MAGIC {
        return Err(StoreError::InvalidMagic {
            offset: offset_u64,
            found: magic,
        });
    }

    if remaining < HEADER_LEN {
        return Ok(DecodeOutcome::TornTail(remaining));
    }

    let tag = buf[offset + 4];
    let record_type = RecordType::from_tag(tag, offset_u64)?;
    let lsn = read_u64_le(&buf[offset + 5..offset + 13], offset_u64)?;
    let key_len = read_u32_le(&buf[offset + 13..offset + 17], offset_u64)? as usize;
    let val_len = read_u32_le(&buf[offset + 17..offset + 21], offset_u64)? as usize;

    validate_header_lengths(
        record_type,
        key_len,
        val_len,
        max_key_bytes,
        max_value_bytes,
        offset_u64,
    )?;

    let frame_len = HEADER_LEN
        .checked_add(key_len)
        .and_then(|n| n.checked_add(val_len))
        .and_then(|n| n.checked_add(CRC_LEN))
        .ok_or_else(|| StoreError::CorruptHeader {
            offset: offset_u64,
            reason: "record frame length overflow".to_string(),
        })?;

    if remaining < frame_len {
        return Ok(DecodeOutcome::TornTail(remaining));
    }

    let frame_end = offset + frame_len;
    let crc_start = frame_end - CRC_LEN;
    let expected = read_u32_le(&buf[crc_start..frame_end], offset_u64)?;
    let actual = crc32fast::hash(&buf[offset..crc_start]);

    if actual != expected {
        return Err(StoreError::ChecksumMismatch {
            offset: offset_u64,
            lsn,
            expected,
            actual,
        });
    }

    let key_start = offset + HEADER_LEN;
    let key_end = key_start + key_len;
    let val_end = key_end + val_len;

    let record = WalRecord {
        record_type,
        lsn,
        key: buf[key_start..key_end].to_vec(),
        value: buf[key_end..val_end].to_vec(),
    };

    Ok(DecodeOutcome::Record {
        record,
        next_offset: frame_end,
    })
}

fn validate_header_lengths(
    record_type: RecordType,
    key_len: usize,
    val_len: usize,
    max_key_bytes: usize,
    max_value_bytes: usize,
    offset: u64,
) -> Result<()> {
    if key_len > max_key_bytes {
        return Err(StoreError::CorruptHeader {
            offset,
            reason: format!("key_len {key_len} exceeds limit {max_key_bytes}"),
        });
    }
    if val_len > max_value_bytes {
        return Err(StoreError::CorruptHeader {
            offset,
            reason: format!("val_len {val_len} exceeds limit {max_value_bytes}"),
        });
    }
    match record_type {
        RecordType::Put => {
            if key_len == 0 {
                return Err(StoreError::CorruptHeader {
                    offset,
                    reason: "Put record has empty key".to_string(),
                });
            }
        }
        RecordType::Delete => {
            if key_len == 0 || val_len != 0 {
                return Err(StoreError::CorruptHeader {
                    offset,
                    reason: "Delete record requires non-empty key and empty value".to_string(),
                });
            }
        }
        RecordType::Clear => {
            if key_len != 0 || val_len != 0 {
                return Err(StoreError::CorruptHeader {
                    offset,
                    reason: "Clear record requires empty key and empty value".to_string(),
                });
            }
        }
    }
    Ok(())
}

fn read_array4(slice: &[u8], offset: u64) -> Result<[u8; 4]> {
    slice.try_into().map_err(|_| StoreError::CorruptHeader {
        offset,
        reason: "failed to read 4-byte field".to_string(),
    })
}

fn read_u32_le(slice: &[u8], offset: u64) -> Result<u32> {
    let bytes = read_array4(slice, offset)?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64_le(slice: &[u8], offset: u64) -> Result<u64> {
    let bytes: [u8; 8] = slice.try_into().map_err(|_| StoreError::CorruptHeader {
        offset,
        reason: "failed to read 8-byte field".to_string(),
    })?;
    Ok(u64::from_le_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_put_delete_clear() -> Result<()> {
        let mut buf = BytesMut::new();
        encode_parts_into(RecordType::Put, 1, b"alpha", b"beta", &mut buf)?;
        encode_parts_into(RecordType::Delete, 2, b"alpha", b"", &mut buf)?;
        encode_parts_into(RecordType::Clear, 3, b"", b"", &mut buf)?;

        let r1 = decode_at(&buf, 0, 1024, 1024)?;
        let DecodeOutcome::Record {
            record: rec1,
            next_offset: off2,
        } = r1
        else {
            return Err(StoreError::Protocol("expected first record".to_string()));
        };
        let expected1 = WalRecord::put(1, b"alpha".to_vec(), b"beta".to_vec());
        assert_eq!(rec1, expected1);

        let r2 = decode_at(&buf, off2, 1024, 1024)?;
        let DecodeOutcome::Record {
            record: rec2,
            next_offset: off3,
        } = r2
        else {
            return Err(StoreError::Protocol("expected second record".to_string()));
        };
        let expected2 = WalRecord::delete(2, b"alpha".to_vec());
        assert_eq!(rec2, expected2);

        let r3 = decode_at(&buf, off3, 1024, 1024)?;
        let DecodeOutcome::Record {
            record: rec3,
            next_offset: end,
        } = r3
        else {
            return Err(StoreError::Protocol("expected third record".to_string()));
        };
        assert_eq!(rec3, WalRecord::clear(3));
        assert_eq!(end, buf.len());
        Ok(())
    }

    #[test]
    fn every_torn_tail_cut_point_is_detected() -> Result<()> {
        let key = b"session:99".to_vec();
        let val = b"payload-data-123".to_vec();
        let rec = WalRecord::put(42, key, val);
        let encoded = rec.encode()?;

        for cut in 1..encoded.len() {
            let outcome = decode_at(&encoded[..cut], 0, 1024, 1024)?;
            assert_eq!(outcome, DecodeOutcome::TornTail(cut));
        }
        Ok(())
    }

    #[test]
    fn bit_flip_detected_by_crc32() -> Result<()> {
        let rec = WalRecord::put(7, b"key".to_vec(), b"value".to_vec());
        let mut raw = rec.encode()?.to_vec();
        let target_idx = HEADER_LEN + 1;
        raw[target_idx] ^= 0x01;

        let res = decode_at(&raw, 0, 1024, 1024);
        assert!(matches!(res, Err(StoreError::ChecksumMismatch { .. })));
        Ok(())
    }
}
