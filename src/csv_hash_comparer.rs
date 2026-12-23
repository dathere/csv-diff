use crate::csv_headers::*;
use crate::csv_parse_result::{CsvLeftRightParseResult, Position, RecordHashWithPosition};
use crate::csv_parser_hasher::HashMapValue;
use crate::diff_result::*;
use crate::diff_row::*;
use ahash::AHashMap as HashMap;
use std::cmp::max;
use std::io::Read;
use std::io::Seek;

pub(crate) struct CsvHashComparer<R: Read + Seek> {
    csv_records_left_map: CsvHashValueMap,
    csv_records_right_map: CsvHashValueMap,
    max_capacity_left_map: usize,
    max_capacity_right_map: usize,
    csv_seek_left_reader: csv::Reader<R>,
    csv_seek_right_reader: csv::Reader<R>,
    diff_records: Vec<DiffByteRecord>,
}

trait ParseRecord {
    fn parse_record<R: Read + Seek>(
        self,
        reader_left: &mut csv::Reader<R>,
        reader_right: &mut csv::Reader<R>,
    ) -> csv::Result<csv::ByteRecord>;
}

impl ParseRecord for &CsvLeftRightParseResult<RecordHashWithPosition> {
    fn parse_record<R: Read + Seek>(
        self,
        reader_left: &mut csv::Reader<R>,
        reader_right: &mut csv::Reader<R>,
    ) -> csv::Result<csv::ByteRecord> {
        match self {
            CsvLeftRightParseResult::Left(left) => read_record_at(reader_left, left.pos),
            CsvLeftRightParseResult::Right(right) => read_record_at(reader_right, right.pos),
        }
    }
}

fn read_record_at<R: Read + Seek>(
    reader: &mut csv::Reader<R>,
    pos: Position,
) -> csv::Result<csv::ByteRecord> {
    reader.seek(pos.into())?;
    let mut byte_record = csv::ByteRecord::new();
    if reader.read_byte_record(&mut byte_record)? {
        Ok(byte_record)
    } else {
        // the CSV got shorter since it has been hashed
        Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("CSV record at line {} no longer exists", pos.line),
        )
        .into())
    }
}

fn read_modified<R: Read + Seek>(
    reader_left: &mut csv::Reader<R>,
    reader_right: &mut csv::Reader<R>,
    pos_left: Position,
    pos_right: Position,
) -> csv::Result<DiffByteRecord> {
    let left_byte_record = read_record_at(reader_left, pos_left)?;
    let right_byte_record = read_record_at(reader_right, pos_right)?;
    let field_indices = modified_field_indices(&left_byte_record, &right_byte_record);
    Ok(DiffByteRecord::Modify {
        delete: ByteRecordLineInfo::new(left_byte_record, pos_left.line),
        add: ByteRecordLineInfo::new(right_byte_record, pos_right.line),
        field_indices,
    })
}

impl<R: Read + std::io::Seek> CsvHashComparer<R> {
    // TODO: maybe we can simplify this to only take one capacity and use it for both?
    // But keep in mind, we would loose on flexibility (one csv is very small and one very big?)
    pub fn with_capacity_and_reader(
        left_capacity: usize,
        right_capacity: usize,
        left_reader: csv::Reader<R>,
        right_reader: csv::Reader<R>,
    ) -> Self {
        Self {
            csv_records_left_map: HashMap::with_capacity(left_capacity),
            csv_records_right_map: HashMap::with_capacity(right_capacity),
            max_capacity_left_map: left_capacity,
            max_capacity_right_map: right_capacity,
            csv_seek_left_reader: left_reader,
            csv_seek_right_reader: right_reader,
            diff_records: Vec::new(),
        }
    }

    pub fn compare_csv_left_right_parse_result(
        &mut self,
        csv_left_right_parse_results: impl IntoIterator<
            Item = CsvLeftRightParseResult<RecordHashWithPosition>,
        >,
    ) -> csv::Result<DiffByteRecords> {
        let (csv_seek_left_reader, csv_seek_right_reader) = (
            &mut self.csv_seek_left_reader,
            &mut self.csv_seek_right_reader,
        );
        let headers_parsed: HeadersParsed = (
            csv_seek_left_reader
                .has_headers()
                .then(|| csv_seek_left_reader.byte_headers().cloned()),
            csv_seek_right_reader
                .has_headers()
                .then(|| csv_seek_right_reader.byte_headers().cloned()),
        )
            .into();

        let headers: Headers = headers_parsed.try_into()?;

        let mut csv_left_right_parse_results = csv_left_right_parse_results.into_iter();

        let (num_columns, first_few) = match headers.max_num_cols() {
            nc @ Some(_) => (nc, Default::default()),
            None => match (
                csv_left_right_parse_results.next(),
                csv_left_right_parse_results.next(),
            ) {
                (Some(first), Some(second)) => {
                    let (first_num_cols, second_num_cols) = (
                        first
                            .parse_record(
                                &mut self.csv_seek_left_reader,
                                &mut self.csv_seek_right_reader,
                            )?
                            .len(),
                        second
                            .parse_record(
                                &mut self.csv_seek_left_reader,
                                &mut self.csv_seek_right_reader,
                            )?
                            .len(),
                    );
                    (
                        Some(max(first_num_cols, second_num_cols)),
                        [Some(first), Some(second)],
                    )
                }
                (None, Some(first)) | (Some(first), None) => (
                    Some(
                        first
                            .parse_record(
                                &mut self.csv_seek_left_reader,
                                &mut self.csv_seek_right_reader,
                            )?
                            .len(),
                    ),
                    [Some(first), None],
                ),
                (None, None) => (None, [None, None]),
            },
        };

        for csv_left_right_parse_result in first_few
            .into_iter()
            .flatten()
            .chain(csv_left_right_parse_results)
        {
            match csv_left_right_parse_result {
                CsvLeftRightParseResult::Left(left_record_res) => {
                    let pos_left = left_record_res.pos;
                    let key = left_record_res.key();
                    let record_hash_left = left_record_res.record_hash_num();
                    match self.csv_records_right_map.get_mut(&key) {
                        Some(hash_map_val) => {
                            if let HashMapValue::Initial(ref record_hash_right, ref pos_right) =
                                hash_map_val
                            {
                                if record_hash_left != *record_hash_right {
                                    *hash_map_val = HashMapValue::Modified(pos_left, *pos_right);
                                } else {
                                    *hash_map_val = HashMapValue::Equal((), ());
                                }
                            }
                        }
                        None => {
                            self.csv_records_left_map
                                .insert(key, HashMapValue::Initial(record_hash_left, pos_left));
                        }
                    }
                    if self.max_capacity_right_map > 0
                        && pos_left.line % self.max_capacity_right_map as u64 == 0
                    {
                        for (_k, v) in self
                            .csv_records_right_map
                            .extract_if(|_k, v| !matches!(v, HashMapValue::Initial(..)))
                        {
                            match v {
                                HashMapValue::Equal(..) => {
                                    // nothing to do - will be removed
                                }
                                HashMapValue::Modified(pos_left, pos_right) => {
                                    self.diff_records.push(read_modified(
                                        &mut self.csv_seek_left_reader,
                                        &mut self.csv_seek_right_reader,
                                        pos_left,
                                        pos_right,
                                    )?);
                                }
                                HashMapValue::Initial(..) => {
                                    unreachable!("reached a hashmap value that shouldn't be there")
                                }
                            }
                        }
                    }
                }
                CsvLeftRightParseResult::Right(right_record_res) => {
                    let pos_right = right_record_res.pos;
                    let key = right_record_res.key();
                    let record_hash_right = right_record_res.record_hash_num();
                    match self.csv_records_left_map.get_mut(&key) {
                        Some(hash_map_val) => {
                            if let HashMapValue::Initial(ref record_hash_left, ref pos_left) =
                                hash_map_val
                            {
                                if *record_hash_left != record_hash_right {
                                    *hash_map_val = HashMapValue::Modified(*pos_left, pos_right);
                                } else {
                                    *hash_map_val = HashMapValue::Equal((), ());
                                }
                            }
                        }
                        None => {
                            self.csv_records_right_map
                                .insert(key, HashMapValue::Initial(record_hash_right, pos_right));
                        }
                    }
                    if self.max_capacity_left_map > 0
                        && pos_right.line % self.max_capacity_left_map as u64 == 0
                    {
                        for (_k, v) in self
                            .csv_records_left_map
                            .extract_if(|_k, v| !matches!(v, HashMapValue::Initial(..)))
                        {
                            match v {
                                HashMapValue::Equal(..) => {
                                    // nothing to do - will be removed
                                }
                                HashMapValue::Modified(pos_left, pos_right) => {
                                    self.diff_records.push(read_modified(
                                        &mut self.csv_seek_left_reader,
                                        &mut self.csv_seek_right_reader,
                                        pos_left,
                                        pos_right,
                                    )?);
                                }
                                HashMapValue::Initial(..) => {
                                    unreachable!("reached a hashmap value that shouldn't be there")
                                }
                            }
                        }
                    }
                }
            }
        }

        let mut diff_records = std::mem::take(&mut self.diff_records);
        for value in std::mem::take(&mut self.csv_records_left_map).into_values() {
            match value {
                HashMapValue::Initial(_hash, pos) => {
                    let byte_record = read_record_at(&mut self.csv_seek_left_reader, pos)?;
                    diff_records.push(DiffByteRecord::Delete(ByteRecordLineInfo::new(
                        byte_record,
                        pos.line,
                    )));
                }
                HashMapValue::Modified(pos_left, pos_right) => {
                    diff_records.push(read_modified(
                        &mut self.csv_seek_left_reader,
                        &mut self.csv_seek_right_reader,
                        pos_left,
                        pos_right,
                    )?);
                }
                HashMapValue::Equal(..) => {}
            }
        }

        for value in std::mem::take(&mut self.csv_records_right_map).into_values() {
            match value {
                HashMapValue::Initial(_hash, pos) => {
                    let byte_record = read_record_at(&mut self.csv_seek_right_reader, pos)?;
                    diff_records.push(DiffByteRecord::Add(ByteRecordLineInfo::new(
                        byte_record,
                        pos.line,
                    )));
                }
                HashMapValue::Modified(pos_left, pos_right) => {
                    diff_records.push(read_modified(
                        &mut self.csv_seek_left_reader,
                        &mut self.csv_seek_right_reader,
                        pos_left,
                        pos_right,
                    )?);
                }
                HashMapValue::Equal(..) => {}
            }
        }

        Ok(DiffByteRecords::new(diff_records, headers, num_columns))
    }
}
