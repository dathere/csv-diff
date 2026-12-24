use std::hash::Hasher;
use xxhash_rust::xxh3::Xxh3;

pub(crate) trait CsvHasherExt {
    fn hash_key_fields(&self, key_fields_idx: &[usize]) -> u128;

    fn hash_record(&self) -> u128;
}

// Field bytes alone are ambiguous: `1,23` and `12,3` both concatenate to `123`.
// Every hash below therefore also covers the field count and each field's length,
// which makes the hashed byte stream an injective encoding of the fields.
#[inline]
fn write_len(hasher: &mut Xxh3, len: usize) {
    hasher.write(&(len as u64).to_le_bytes());
}

impl CsvHasherExt for csv::ByteRecord {
    #[inline]
    fn hash_key_fields(&self, key_fields_idx: &[usize]) -> u128 {
        let mut hasher = Xxh3::new();
        let key_fields = key_fields_idx.iter().filter_map(|k_idx| self.get(*k_idx));

        for key_field in key_fields {
            write_len(&mut hasher, key_field.len());
            hasher.write(key_field);
        }
        hasher.digest128()
    }

    #[inline]
    fn hash_record(&self) -> u128 {
        // Key fields are included on purpose: leaving them out was not measurably faster,
        // and slower for keys that split the record into several parts to hash.
        let mut hasher = Xxh3::new();
        // field count and lengths are batched through a stack buffer,
        // as many tiny `update` calls are much slower than a few larger ones
        let mut buf = [0u8; 256];
        let mut n = 0;
        for len in std::iter::once(self.len()).chain(self.iter().map(<[u8]>::len)) {
            if n == buf.len() {
                hasher.update(&buf);
                n = 0;
            }
            buf[n..n + 8].copy_from_slice(&(len as u64).to_le_bytes());
            n += 8;
        }
        hasher.update(&buf[..n]);
        // all field bytes in one `update`, as they are contiguous in the record
        hasher.update(self.as_slice());
        hasher.digest128()
    }
}

#[cfg(test)]
mod tests {
    use super::CsvHasherExt;
    use csv::ByteRecord;

    #[test]
    fn hash_record_respects_field_boundaries() {
        let a = ByteRecord::from(vec!["map", "1", "23"]);
        let b = ByteRecord::from(vec!["map", "12", "3"]);
        assert_eq!(a.as_slice(), b.as_slice());
        assert_ne!(a.hash_record(), b.hash_record());
    }

    #[test]
    fn hash_record_respects_trailing_empty_field() {
        let a = ByteRecord::from(vec!["a", "b"]);
        let b = ByteRecord::from(vec!["a", "b", ""]);
        assert_ne!(a.hash_record(), b.hash_record());
    }

    #[test]
    fn hash_record_equal_for_equal_records() {
        let a = ByteRecord::from(vec!["map", "1", "23"]);
        let b = ByteRecord::from(vec!["map", "1", "23"]);
        assert_eq!(a.hash_record(), b.hash_record());
    }

    #[test]
    fn hash_key_fields_respects_field_boundaries() {
        let a = ByteRecord::from(vec!["1", "23", "x"]);
        let b = ByteRecord::from(vec!["12", "3", "x"]);
        assert_ne!(a.hash_key_fields(&[0, 1]), b.hash_key_fields(&[0, 1]));
        assert_eq!(a.hash_key_fields(&[2]), b.hash_key_fields(&[2]));
    }
}
