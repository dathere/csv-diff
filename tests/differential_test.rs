//! Compares both diff implementations with a simple reference implementation
//! on random CSVs. The seeds are fixed, so failures are reproducible.

#[cfg(not(feature = "rayon-threads"))]
use csv_diff::csv_hash_task_spawner::{
    CsvHashTaskSpawnerBuilderStdThreads, CsvHashTaskSpawnerLocalBuilderCrossbeam,
};
use csv_diff::{
    csv_diff::{CsvByteDiffBuilder, CsvByteDiffLocalBuilder},
    diff_row::{ByteRecordLineInfo, DiffByteRecord},
};
use std::{collections::BTreeMap, io::Cursor};

const SEEDS: u64 = 300;

// 256 is the size of the batches in which rows are sent for comparison.
const ROW_COUNTS: [usize; 16] = [
    0, 1, 2, 5, 9, 10, 11, 30, 101, 255, 256, 257, 512, 513, 1000, 3000,
];

type Row = Vec<Vec<u8>>;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

struct Case {
    left: Vec<u8>,
    right: Vec<u8>,
    has_headers: bool,
    key_columns: Vec<usize>,
}

impl Case {
    fn generate(seed: u64) -> Self {
        let rng = &mut Rng::new(seed);
        let num_columns = 3 + rng.below(4);
        let num_rows = ROW_COUNTS[rng.below(ROW_COUNTS.len())];
        let has_headers = rng.below(4) != 0;
        let key_columns = if rng.below(3) == 0 {
            vec![0, 2]
        } else {
            vec![0]
        };

        let left: Vec<Row> = (0..num_rows)
            .map(|id| random_row(rng, id, num_columns))
            .collect();
        let mut right: Vec<Row> = left
            .iter()
            .filter_map(|row| mutate_row(rng, row.clone()))
            .collect();
        for i in 0..num_rows / 10 + rng.below(3) {
            right.push(random_row(rng, num_rows + i, num_columns));
        }
        for i in (1..right.len()).rev() {
            right.swap(i, rng.below(i + 1));
        }

        Self {
            left: to_csv(has_headers, num_columns, &left),
            right: to_csv(has_headers, num_columns, &right),
            has_headers,
            key_columns,
        }
    }

    fn reader(&self, csv: &[u8]) -> csv::Reader<Cursor<Vec<u8>>> {
        csv::ReaderBuilder::new()
            .has_headers(self.has_headers)
            .flexible(true)
            .from_reader(Cursor::new(csv.to_vec()))
    }

    fn rows_by_key(&self, csv: &[u8]) -> BTreeMap<Row, ByteRecordLineInfo> {
        self.reader(csv)
            .into_byte_records()
            .map(|record| {
                let record = record.expect("valid csv");
                let key = self
                    .key_columns
                    .iter()
                    .map(|&i| record[i].to_vec())
                    .collect();
                let line = record.position().expect("a record position").line();
                (key, ByteRecordLineInfo::new(record, line))
            })
            .collect()
    }

    fn expected(&self) -> Vec<String> {
        let left = self.rows_by_key(&self.left);
        let mut right = self.rows_by_key(&self.right);
        let mut diffs = Vec::new();
        for (key, delete) in left {
            match right.remove(&key) {
                None => diffs.push(DiffByteRecord::Delete(delete)),
                Some(add) => {
                    let (l, r) = (delete.byte_record(), add.byte_record());
                    let field_indices: Vec<_> = (0..l.len().max(r.len()))
                        .filter(|&i| l.get(i) != r.get(i))
                        .collect();
                    if !field_indices.is_empty() {
                        diffs.push(DiffByteRecord::Modify {
                            delete,
                            add,
                            field_indices,
                        });
                    }
                }
            }
        }
        diffs.extend(right.into_values().map(DiffByteRecord::Add));
        normalize(&diffs)
    }

    fn diff_local(&self) -> Vec<String> {
        #[cfg(feature = "rayon-threads")]
        let builder = CsvByteDiffLocalBuilder::new();
        #[cfg(not(feature = "rayon-threads"))]
        let builder = CsvByteDiffLocalBuilder::new(CsvHashTaskSpawnerLocalBuilderCrossbeam::new());

        let diffs = builder
            .primary_key_columns(self.key_columns.clone())
            .build()
            .expect("valid builder")
            .diff(
                self.reader(&self.left).into(),
                self.reader(&self.right).into(),
            )
            .expect("diff succeeds");
        normalize(diffs.as_slice())
    }

    fn diff_streaming(&self) -> Vec<String> {
        #[cfg(feature = "rayon-threads")]
        let builder = CsvByteDiffBuilder::new();
        #[cfg(not(feature = "rayon-threads"))]
        let builder = CsvByteDiffBuilder::new(CsvHashTaskSpawnerBuilderStdThreads::new());

        let diffs = builder
            .primary_key_columns(self.key_columns.clone())
            .build()
            .expect("valid builder")
            .diff(
                self.reader(&self.left).into(),
                self.reader(&self.right).into(),
            )
            .collect::<csv_diff::Result<Vec<_>>>()
            .expect("diff succeeds");
        normalize(&diffs)
    }
}

fn random_field(rng: &mut Rng) -> Vec<u8> {
    const PARTS: [&str; 10] = [
        "",
        "a",
        "b",
        "1",
        "12",
        "23",
        "x,y",
        "q\"q",
        "line\nbreak",
        " ",
    ];
    (0..rng.below(3))
        .flat_map(|_| PARTS[rng.below(PARTS.len())].bytes())
        .collect()
}

fn random_row(rng: &mut Rng, id: usize, num_columns: usize) -> Row {
    let mut row: Row = (0..num_columns).map(|_| random_field(rng)).collect();
    row[0] = format!("k{id}").into_bytes();
    row
}

fn mutate_row(rng: &mut Rng, mut row: Row) -> Option<Row> {
    match rng.below(12) {
        0 => return None,
        1 | 2 => {
            let column = 1 + rng.below(row.len() - 1);
            row[column] = random_field(rng);
        }
        // move the boundary between two fields, but keep the row's bytes
        3 => {
            let joined = [row[1].as_slice(), row[2].as_slice()].concat();
            let (left, right) = joined.split_at(rng.below(joined.len() + 1));
            (row[1], row[2]) = (left.to_vec(), right.to_vec());
        }
        4 => row.push(random_field(rng)),
        // the first three columns can be part of the key
        5 if row.len() > 3 => {
            row.pop();
        }
        _ => {}
    }
    Some(row)
}

fn to_csv(has_headers: bool, num_columns: usize, rows: &[Row]) -> Vec<u8> {
    let mut writer = csv::WriterBuilder::new()
        .flexible(true)
        .from_writer(Vec::new());
    if has_headers {
        writer
            .write_record((0..num_columns).map(|i| format!("header{i}")))
            .expect("can write header");
    }
    for row in rows {
        writer.write_record(row).expect("can write row");
    }
    writer.into_inner().expect("can flush")
}

/// Sorted, because the order of diffs is unspecified. Not deduplicated, so that
/// a diff that is reported twice is a mismatch.
fn normalize(diffs: &[DiffByteRecord]) -> Vec<String> {
    let mut diffs: Vec<_> = diffs.iter().map(|diff| format!("{diff:?}")).collect();
    diffs.sort_unstable();
    diffs
}

fn assert_same_diffs(name: &str, seed: u64, actual: &[String], expected: &[String]) {
    if let Some(i) =
        (0..actual.len().max(expected.len())).find(|&i| actual.get(i) != expected.get(i))
    {
        panic!(
            "{name} differs from the reference for seed {seed} ({} diffs, expected {}), first mismatch:\n  \
             actual:   {:?}\n  expected: {:?}",
            actual.len(),
            expected.len(),
            actual.get(i),
            expected.get(i),
        );
    }
}

#[test]
fn diffs_match_reference_implementation() {
    for seed in 1..=SEEDS {
        let case = Case::generate(seed);
        let expected = case.expected();
        assert_same_diffs("CsvByteDiffLocal", seed, &case.diff_local(), &expected);
        assert_same_diffs("CsvByteDiff", seed, &case.diff_streaming(), &expected);
    }
}
