use std::fmt;
use thiserror::Error;

/// Which of the two CSVs a [`CsvDiffError`] refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Side::Left => "left",
            Side::Right => "right",
        })
    }
}

/// Errors that can occur while diffing two CSVs.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CsvDiffError {
    #[error(transparent)]
    Csv(#[from] csv::Error),
    /// A primary key column index is not present in a record.
    ///
    /// When both CSVs are affected, which `side` is reported is unspecified: the streaming
    /// API reports whichever error arrives first, so it can differ between identical runs.
    #[error(
        "primary key column index {column} (0-based) is out of range in the {side} CSV at line {line}: the record has {len} fields"
    )]
    KeyColumnOutOfRange {
        side: Side,
        line: u64,
        /// 0-based index of the highest primary key column.
        column: usize,
        len: usize,
    },
    /// A primary key occurs more than once in one CSV. Only reported for a side that has
    /// [`DuplicateKeyCheck::On`](crate::csv_diff::DuplicateKeyCheck::On).
    ///
    /// `line` is the line of the first repeat within that CSV, so it is the same on every run.
    /// When both CSVs contain duplicates, which `side` is reported is unspecified.
    #[error("duplicate primary key in the {side} CSV at line {line}")]
    DuplicateKey { side: Side, line: u64 },
}

/// Errors produced by a parser, before it is known which side they belong to.
#[derive(Debug)]
pub(crate) enum ParseError {
    Csv(csv::Error),
    KeyColumnOutOfRange {
        line: u64,
        column: usize,
        len: usize,
    },
    DuplicateKey {
        line: u64,
    },
}

impl From<csv::Error> for ParseError {
    fn from(e: csv::Error) -> Self {
        ParseError::Csv(e)
    }
}

impl ParseError {
    pub(crate) fn with_side(self, side: Side) -> CsvDiffError {
        match self {
            ParseError::Csv(e) => CsvDiffError::Csv(e),
            ParseError::KeyColumnOutOfRange { line, column, len } => {
                CsvDiffError::KeyColumnOutOfRange {
                    side,
                    line,
                    column,
                    len,
                }
            }
            ParseError::DuplicateKey { line } => CsvDiffError::DuplicateKey { side, line },
        }
    }
}

/// Remembers every primary key of one side, if duplicate key detection is enabled.
pub(crate) struct SeenKeys(Option<ahash::AHashSet<u128>>);

impl SeenKeys {
    pub(crate) fn new(check: crate::csv_diff::DuplicateKeyCheck) -> Self {
        use crate::csv_diff::DuplicateKeyCheck;
        Self(match check {
            DuplicateKeyCheck::Off => None,
            DuplicateKeyCheck::On { capacity_hint } => {
                let mut seen = ahash::AHashSet::new();
                if let Some(capacity) = capacity_hint {
                    // a hint is only an optimization; it must never abort the diff
                    let _ = seen.try_reserve(capacity);
                }
                Some(seen)
            }
        })
    }

    #[inline]
    pub(crate) fn check(&mut self, key: u128, record: &csv::ByteRecord) -> Result<(), ParseError> {
        if let Some(seen) = &mut self.0 {
            if !seen.insert(key) {
                return Err(ParseError::DuplicateKey {
                    line: record.position().map_or(0, |p| p.line()),
                });
            }
        }
        Ok(())
    }
}

/// Returns an error if `max_key_idx` is not a valid field index of `record`.
#[inline]
pub(crate) fn check_key_in_range(
    record: &csv::ByteRecord,
    max_key_idx: usize,
) -> Result<(), ParseError> {
    if max_key_idx < record.len() {
        Ok(())
    } else {
        Err(ParseError::KeyColumnOutOfRange {
            line: record.position().map_or(0, |p| p.line()),
            column: max_key_idx,
            len: record.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_key_in_range_rejects_index_past_the_last_field() {
        let record = csv::ByteRecord::from(vec!["a", "b"]);
        assert!(check_key_in_range(&record, 1).is_ok());
        match check_key_in_range(&record, 2) {
            Err(ParseError::KeyColumnOutOfRange { column, len, .. }) => {
                assert_eq!((column, len), (2, 2));
            }
            other => panic!("expected KeyColumnOutOfRange, got {other:?}"),
        }
    }

    #[test]
    fn seen_keys_reports_only_a_repeated_key_and_only_when_on() {
        use crate::csv_diff::DuplicateKeyCheck;
        let record = csv::ByteRecord::from(vec!["a"]);
        let mut off = SeenKeys::new(DuplicateKeyCheck::Off);
        assert!(off.check(1, &record).is_ok());
        assert!(off.check(1, &record).is_ok());
        let mut on = SeenKeys::new(DuplicateKeyCheck::On {
            capacity_hint: Some(2),
        });
        assert!(on.check(1, &record).is_ok());
        assert!(on.check(2, &record).is_ok());
        assert!(matches!(
            on.check(1, &record),
            Err(ParseError::DuplicateKey { .. })
        ));
    }
}
