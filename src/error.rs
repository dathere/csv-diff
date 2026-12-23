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
        }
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
}
