<h1 style="text-align: center;">qsv-diff</h1>

<h3 style="text-align: center;">
	Find the difference between two CSVs - with ludicrous speed!🚀
</h3>

</br>

<p style="text-align: center;">
<!-- Tests status -->
  <a href="https://github.com/dathere/csv-diff/actions/workflows/ci.yml">
    <img alt="CI Status" src="https://img.shields.io/github/actions/workflow/status/dathere/csv-diff/ci.yml?branch=main&color=B5E8E0&logoColor=D9E0EE&label=CI&labelColor=302D41&style=for-the-badge" />
  </a>
<!-- Crates version -->
  <a href="https://crates.io/crates/qsv-diff">
    <img src="https://img.shields.io/crates/v/qsv-diff.svg?style=for-the-badge&logo=rust&color=C9CBFF&logoColor=D9E0EE&labelColor=302D41"
    alt="Crates.io version" />
  </a>
  <!-- Downloads -->
  <a href="https://crates.io/crates/qsv-diff">
    <img src="https://img.shields.io/crates/d/qsv-diff.svg?style=for-the-badge&color=F2CDCD&logoColor=D9E0EE&labelColor=302D41"
      alt="Downloads" />
  </a>
  <!-- docs.rs docs -->
  <a href="https://docs.rs/qsv-diff">
    <img src="https://img.shields.io/badge/docs-latest-blue.svg?style=for-the-badge&color=DDB6F2&logoColor=D9E0EE&labelColor=302D41"
      alt="docs.rs docs" />
  </a>
</p>

--------------

## A fork of csv-diff
`qsv-diff` is a fork of [`csv-diff`](https://crates.io/crates/csv-diff) ([source](https://gitlab.com/janriemer/csv-diff)), created by [Jan Riemer](https://gitlab.com/janriemer). The design, the diffing algorithm and most of the code are his work. Thank you, Jan!

[datHere](https://dathere.com) maintains this fork for [qsv](https://github.com/dathere/qsv).

### Differences between csv-diff and qsv-diff
Compared with `csv-diff` 0.1.2:

| | `csv-diff` 0.1.2 | `qsv-diff` 0.2 |
|---|---|---|
| Same bytes, split differently into fields (`1,23` and `12,3`) | change is missed | reported as modified |
| Primary key column doesn't exist in a record | column is ignored, so differences can be missed | error with side, line and column |
| Duplicate primary keys | not detected; results can change between runs | optional check for each side, which reports the line of the first repeat |
| Fields that exist on only one side | missing from `field_indices` | included in `field_indices` |
| `CsvByteDiffLocal`: CSV can't be re-read after hashing | panics | returns an error |
| `CsvByteDiff`: no headers and only one rayon thread | can hang | works |
| Error type | `csv::Error` | `CsvDiffError`, which also contains CSV errors |
| `CsvByteDiff`: when rows are compared | one by one, as they are read | in batches of 256, so differences can show up later with slow inputs |

What stays the same: the diffing approach, the module names, the Cargo features, the MSRV and the license.

`qsv-diff` is also 14-19% faster in this benchmark (1,000,000 rows x 9 columns, Apple M4 Max, median of 5 rounds):

| | `csv-diff` 0.1.2 | `qsv-diff` 0.2 |
|---|---|---|
| `CsvByteDiff`, identical files | 204 ms | 165 ms |
| `CsvByteDiff`, 10% modified and shuffled | 548 ms | 466 ms |
| `CsvByteDiffLocal`, identical files | 193 ms, 180 MB | 163 ms, 131 MB |
| `CsvByteDiffLocal`, 10% modified and shuffled | 680 ms, 349 MB | 588 ms, 316 MB |

Peak memory of `CsvByteDiff` is unchanged.

See the [changelog](CHANGELOG.md) for all changes. Please report problems with this fork [here](https://github.com/dathere/csv-diff/issues), not to the original project.

### Migrating from csv-diff
Replace the dependency `csv-diff` with `qsv-diff`, and `csv_diff::` with `qsv_diff::` at the start of paths. Module names are unchanged, e.g. `csv_diff::csv_diff::CsvByteDiff` is now `qsv_diff::csv_diff::CsvByteDiff`. Errors are now of type `CsvDiffError` instead of `csv::Error`.

## Documentation
https://docs.rs/qsv-diff

## Used in qsv
`qsv-diff` is powering [qsv's `diff`](https://github.com/dathere/qsv/blob/master/src/cmd/diff.rs) command! If you need a CLI tool for comparing CSVs or you want to do all kinds of crazy operations on your CSV data, you should definitely check out [qsv](https://github.com/dathere/qsv)!

## ✨ Highlights
- 🚀 fastest CSV-diffing library in the world
    - compare two CSVs with 1,000,000 rows x 9 columns in __under 600ms__
- 🧵🧶 thread-pool agnostic
    - use your existing thread-pool (e.g. [rayon][rayon]) or use threads directly (via [crossbeam][crossbeam-scope]); configurable via [Cargo features](#getting-started)

[rayon]: https://docs.rs/rayon/1.5.0/rayon/
[crossbeam-scope]: https://docs.rs/crossbeam/0.8.0/crossbeam/thread/fn.scope.html

## Example
```rust
use std::io::Cursor;
use qsv_diff::{csv_diff::CsvByteDiffLocal, csv::Csv};
use qsv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
use std::collections::HashSet;
use std::iter::FromIterator;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // some csv data with a header, where the first column is a unique id
    let csv_data_left = "id,name,kind\n\
                        1,lemon,fruit\n\
                        2,strawberry,fruit";
    let csv_data_right = "id,name,kind\n\
                        1,lemon,fruit\n\
                        2,strawberry,nut";

    let csv_byte_diff = CsvByteDiffLocal::new()?;

    let mut diff_byte_records = csv_byte_diff.diff(
        Csv::with_reader_seek(csv_data_left.as_bytes()),
        Csv::with_reader_seek(csv_data_right.as_bytes()),
    )?;

    diff_byte_records.sort_by_line();

    let diff_byte_rows = diff_byte_records.as_slice();

    assert_eq!(
        diff_byte_rows,
        &[DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["2", "strawberry", "fruit"]),
                3
            ),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["2", "strawberry", "nut"]), 3),
            field_indices: vec![2]
        }]
    );
    Ok(())
}
```

## Getting Started
In your Cargo.toml file add the following lines under `[dependencies]`:
```toml
qsv-diff = "0.2"
```
This will use a rayon thread-pool, but you can opt-out of it and for example use threads without a thread-pool, by opting in into the `crossbeam-threads` feature (and opting-out of the default features):
```toml
qsv-diff = { version = "0.2", default-features = false, features = ["crossbeam-threads"] }
```

## Use Case
This crate should be used on CSV data that has some sort of *primary key* for uniquely identifying a record.
It is __not__ a general line-by-line diffing crate.
You can imagine dumping a database table in CSV format from your *test* and *production* system and comparing it with each other to find differences.

## Caveats
Due to the fact that this crate is still in it's infancy, there are still some caveats, which we _might_ resolve in the near future:
- if both CSVs have headers, they __must not__ be in a different ordering (see also [#6](https://gitlab.com/janriemer/csv-diff/-/issues/6) and [#3](https://gitlab.com/janriemer/csv-diff/-/issues/3))
- resulting CSV records/lines that have differences are provided as [raw bytes][ByteRecord]; you can use [`StringRecord::from_byte_record`](https://docs.rs/csv/1.1.6/csv/struct.StringRecord.html#method.from_byte_record) , provided by the [csv crate][csv], to try converting them into UTF-8 encoded records.
- documentation must be improved

[csv]: https://docs.rs/csv/1.1.6/csv/
[ByteRecord]: https://docs.rs/csv/1.1.6/csv/struct.ByteRecord.html

## Benchmarks
You can run benchmarks with the following command:
```shell
cargo bench
```

## Safety
This crate is implemented in __100% Safe Rust__, which is ensured by using `#![forbid(unsafe_code)]`.

## MSRV
The Minimum Supported Rust Version for this crate is __1.88__. An increase of MSRV will be indicated by a minor change (according to SemVer).

## Credits
This crate is a fork of [`csv-diff`](https://gitlab.com/janriemer/csv-diff) by Jan Riemer, who did most of the work.

`csv-diff` was inspired by the CLI tool [csvdiff](https://github.com/aswinkarthik/csvdiff) by Aswin Karthik, which is written in Go. Definitely check it out. It is a great tool.

Additionally, this crate would not exist without the awesome Rust community and these fantastic crates 🦀:
- [ahash](https://docs.rs/ahash/0.7.6/ahash/)
- [crossbeam](https://docs.rs/crossbeam/0.8.1/crossbeam/)
- [crossbeam-channel](https://docs.rs/crossbeam-channel/0.5.1/crossbeam_channel/)
- [csv][csv]
- [mown](https://docs.rs/mown/0.2.1/mown/)
- [rayon][rayon]
- [thiserror](https://docs.rs/thiserror/1.0.30/thiserror/)
- [xxhash-rust](https://docs.rs/xxhash-rust/latest)


<br>

-------

<br>

#### License

<sup>
Licensed under either of <a href="LICENSE-APACHE">Apache License, Version
2.0</a> or <a href="LICENSE-MIT">MIT license</a> at your option.
</sup>

<br>

<sub>
Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this crate by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.
</sub>
