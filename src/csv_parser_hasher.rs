use crossbeam_channel::{Receiver, Sender};
use csv::Reader;
use std::collections::HashSet;
use std::io::{Read, Seek};

use crate::csv::Csv;
use crate::csv_hasher::CsvHasherExt;
use crate::csv_parse_result::{
    CsvByteRecordWithHash, CsvLeftRightParseResult, CsvParseResult, CsvParseResultLeft,
    CsvParseResultRight, ParseResultBatch, Position, RecordHash, RecordHashWithPosition,
    RecycleBatch,
};
use crate::error::{check_key_in_range, ParseError, SeenKeys};

impl<R> CsvParseResult<CsvLeftRightParseResult<R>, R> for CsvParseResultLeft<R> {
    #[inline]
    fn new(record_hash: R) -> Self {
        Self {
            csv_left_right_parse_result: CsvLeftRightParseResult::Left(record_hash),
        }
    }
    #[inline]
    fn into_payload(self) -> CsvLeftRightParseResult<R> {
        self.csv_left_right_parse_result
    }
}

impl<R> CsvParseResult<CsvLeftRightParseResult<R>, R> for CsvParseResultRight<R> {
    #[inline]
    fn new(record_hash: R) -> Self {
        Self {
            csv_left_right_parse_result: CsvLeftRightParseResult::Right(record_hash),
        }
    }
    #[inline]
    fn into_payload(self) -> CsvLeftRightParseResult<R> {
        self.csv_left_right_parse_result
    }
}

// Sorted, because both sides must hash the key fields in the same order,
// which the iteration order of a `HashSet` doesn't promise.
fn sorted_key_columns(primary_key_columns: &HashSet<usize>) -> Vec<usize> {
    let mut fields_as_key: Vec<_> = primary_key_columns.iter().copied().collect();
    fields_as_key.sort_unstable();
    fields_as_key
}

// Builders reject an empty key set; 0 keeps an empty set harmless for custom spawners.
#[inline]
fn max_key_idx(sorted_fields_as_key: &[usize]) -> usize {
    sorted_fields_as_key.last().copied().unwrap_or(0)
}

// Sending records one by one makes channel synchronization a bottleneck.
pub(crate) const SEND_BATCH_SIZE: usize = 256;

// Limits memory usage, when the parsers are faster than the comparison.
pub(crate) const MAX_QUEUED_ROWS: usize = 10_000;

pub(crate) struct CsvParserHasherLinesSender<T> {
    sender: Sender<Vec<T>>,
    sender_total_lines: Sender<u64>,
}

impl CsvParserHasherLinesSender<CsvLeftRightParseResult<RecordHashWithPosition>> {
    pub fn new(
        sender: Sender<Vec<CsvLeftRightParseResult<RecordHashWithPosition>>>,
        sender_total_lines: Sender<u64>,
    ) -> Self {
        Self {
            sender,
            sender_total_lines,
        }
    }
    pub fn parse_and_hash<
        R: Read + Seek + Send,
        T: CsvParseResult<CsvLeftRightParseResult<RecordHashWithPosition>, RecordHashWithPosition>,
    >(
        &mut self,
        csv: Csv<R>,
        primary_key_columns: &HashSet<usize>,
    ) -> Result<csv::Reader<R>, ParseError> {
        let (mut csv_reader, duplicate_key_check): (Reader<R>, _) = csv.into_parts();
        let mut seen_keys = SeenKeys::new(duplicate_key_check);
        let mut csv_record = csv::ByteRecord::new();
        // read first record in order to get the number of fields
        if csv_reader.read_byte_record(&mut csv_record)? {
            let fields_as_key = sorted_key_columns(primary_key_columns);
            let max_key_idx = max_key_idx(&fields_as_key);
            // TODO: maybe use this in order to only hash fields that are values and not act
            // as primary keys. We should probably only do this, if primary key field indices are
            // contiguous, because otherwise we will have multiple calls to our hashing function,
            // which could hurt performance.
            // let num_of_fields = csv_record.len();
            // let fields_as_value: Vec<_> = (0..num_of_fields)
            //     .filter(|x| !primary_key_columns.contains(x))
            //     .collect();

            let mut batch = Vec::with_capacity(SEND_BATCH_SIZE);
            let mut line = 1;
            loop {
                check_key_in_range(&csv_record, max_key_idx)?;
                let key = csv_record.hash_key_fields(fields_as_key.as_slice());
                seen_keys.check(key, &csv_record)?;
                // TODO: don't hash all of it -> exclude the key fields (see below)
                let hash_record = csv_record.hash_record();
                let pos = csv_record.position().expect("a record position");
                batch.push(
                    T::new(RecordHashWithPosition::new(
                        key,
                        hash_record,
                        Position::new(pos.byte(), pos.line()),
                    ))
                    .into_payload(),
                );
                if batch.len() == SEND_BATCH_SIZE {
                    let full_batch =
                        std::mem::replace(&mut batch, Vec::with_capacity(SEND_BATCH_SIZE));
                    self.sender.send(full_batch).unwrap();
                }
                line += 1;
                if !csv_reader.read_byte_record(&mut csv_record)? {
                    break;
                }
            }
            self.sender.send(batch).unwrap();
            self.sender_total_lines.send(line).unwrap();
        } else {
            self.sender_total_lines.send(0).unwrap();
        }
        Ok(csv_reader)
    }
}

pub(crate) struct CsvParserHasherSender<T> {
    sender: Sender<T>,
}

impl CsvParserHasherSender<ParseResultBatch> {
    pub fn new(sender: Sender<ParseResultBatch>) -> Self {
        Self { sender }
    }
    pub fn parse_and_hash<
        R: Read + Send,
        T: CsvParseResult<CsvLeftRightParseResult<CsvByteRecordWithHash>, CsvByteRecordWithHash>,
    >(
        &mut self,
        csv: Csv<R>,
        primary_key_columns: &HashSet<usize>,
        receiver_csv_recycle: Receiver<RecycleBatch>,
    ) {
        let mut csv_reader: Reader<R> = csv.into_csv_reader();
        let mut csv_record = csv::ByteRecord::new();
        let fields_as_key = sorted_key_columns(primary_key_columns);
        let max_key_idx = max_key_idx(&fields_as_key);
        let mut batch = Vec::with_capacity(SEND_BATCH_SIZE);
        let mut recycled_records = RecycleBatch::new();
        // TODO: maybe use this in order to only hash fields that are values and not act
        // as primary keys. We should probably only do this, if primary key field indices are
        // contiguous, because otherwise we will have multiple calls to our hashing function,
        // which could hurt performance.
        loop {
            match csv_reader.read_byte_record(&mut csv_record) {
                Ok(true) => {
                    let key = check_key_in_range(&csv_record, max_key_idx)
                        .map(|()| csv_record.hash_key_fields(fields_as_key.as_slice()));
                    let payload = match key {
                        Ok(key) => {
                            let hash_record = csv_record.hash_record();
                            CsvByteRecordWithHash::new(
                                Ok(csv_record),
                                RecordHash::new(key, hash_record),
                            )
                        }
                        Err(e) => CsvByteRecordWithHash::new(Err(e), RecordHash::new(0, 0)),
                    };
                    let is_err = payload.byte_record.is_err();
                    batch.push(T::new(payload).into_payload());
                    if is_err {
                        break;
                    }
                    if batch.len() == SEND_BATCH_SIZE {
                        let full_batch =
                            std::mem::replace(&mut batch, Vec::with_capacity(SEND_BATCH_SIZE));
                        // when the receiver is gone, it doesn't make sense to continue here
                        if self.sender.send(full_batch).is_err() {
                            return;
                        }
                    }
                }
                Ok(false) => break,
                Err(e) => {
                    batch.push(
                        T::new(CsvByteRecordWithHash::new(
                            Err(e.into()),
                            RecordHash::new(0, 0),
                        ))
                        .into_payload(),
                    );
                    break;
                }
            }
            if recycled_records.is_empty() {
                recycled_records = receiver_csv_recycle.try_recv().unwrap_or_default();
            }
            csv_record = recycled_records.pop().unwrap_or_default();
        }
        if !batch.is_empty() {
            // if the receiver is gone, nobody is interested in the remaining rows
            let _ = self.sender.send(batch);
        }
    }
}

#[derive(Debug)]
pub(crate) enum HashMapValue<T, TEq = T> {
    Initial(u128, T),
    Equal(TEq, TEq),
    Modified(T, T),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_columns_are_sorted_regardless_of_insertion_order() {
        let ascending: HashSet<usize> = (0..50).collect();
        let descending: HashSet<usize> = (0..50).rev().collect();
        let expected: Vec<usize> = (0..50).collect();
        assert_eq!(sorted_key_columns(&ascending), expected);
        assert_eq!(sorted_key_columns(&descending), expected);
        assert_eq!(max_key_idx(&expected), 49);
        assert_eq!(max_key_idx(&[]), 0);
    }
}
