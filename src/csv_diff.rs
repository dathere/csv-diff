use crate::csv::Csv;
use crate::csv_hash_comparer::CsvHashComparer;
use crate::csv_hash_receiver_comparer::CsvHashReceiverStreamComparer;
#[cfg(not(feature = "rayon-threads"))]
use crate::csv_hash_task_spawner::CsvHashTaskSpawnerBuilder;
use crate::csv_hash_task_spawner::CsvHashTaskSpawnerLocalBuilder;
#[cfg(feature = "crossbeam-threads")]
use crate::csv_hash_task_spawner::CsvHashTaskSpawnerLocalCrossbeam;
#[cfg(feature = "rayon-threads")]
use crate::csv_hash_task_spawner::CsvHashTaskSpawnerLocalRayon;
use crate::csv_hash_task_spawner::{
    CsvHashTaskLineSenders, CsvHashTaskSenderWithRecycleReceiver, CsvHashTaskSpawner,
    CsvHashTaskSpawnerLocal,
};
#[cfg(feature = "rayon-threads")]
use crate::csv_hash_task_spawner::{CsvHashTaskSpawnerLocalBuilderRayon, CsvHashTaskSpawnerRayon};
use crate::csv_parse_result::{CsvLeftRightParseResult, RecordHashWithPosition};
use crate::csv_parser_hasher::{MAX_QUEUED_ROWS, SEND_BATCH_SIZE};
use crate::diff_result::{DiffByteRecords, DiffByteRecordsIterator};
use crate::error::{CsvDiffError, ParseError, Side};
use crate::thread_scope_strategy::*;
use crossbeam_channel::{bounded, Receiver};
use csv::Reader;
use std::cell::RefCell;
use std::io::{Read, Seek};
use std::marker::PhantomData;
#[cfg(feature = "rayon-threads")]
use std::sync::Arc;
use std::{collections::HashSet, iter::Iterator};
use thiserror::Error;

/// Compare two [CSVs](https://en.wikipedia.org/wiki/Comma-separated_values) lazily with each other (for the eager-/blocking-based variant, see [`CsvByteDiffLocal`](crate::csv_diff::CsvByteDiffLocal)).
///
/// Use this instead of [`CsvByteDiffLocal`](crate::csv_diff::CsvByteDiffLocal), when:
/// - you own your CSV data and you want to use an [`Iterator`](`crate::diff_result::DiffByteRecordsIterator`) for the differences,
///   so you don't have to read all differences into memory
/// - your CSV data structure does __not__ support [`Seek`].
///
/// By default, `CsvByteDiff` uses a [rayon thread-pool](https://docs.rs/rayon/1.5.0/rayon/struct.ThreadPool.html) to compare differences.
/// If you already have an existing rayon thread-pool that you want to use for `CsvByteDiff`, you can construct it with a builder (see also [`rayon_thread_pool`](crate::csv_diff::CsvByteDiffBuilder::rayon_thread_pool) on [`CsvByteDiffBuilder`](CsvByteDiffBuilder)).
/// for using an existing [rayon thread-pool](https://docs.rs/rayon/1.5.0/rayon/struct.ThreadPool.html)
/// when creating `CsvByteDiff`.
///
/// # Example: create `CsvByteDiff` with default values and compare two CSVs byte-wise lazily
#[cfg_attr(
    feature = "rayon-threads",
    doc = r##"
```
use csv_diff::{csv_diff::CsvByteDiff, csv::Csv};
use csv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
use std::collections::HashSet;
use std::iter::FromIterator;
# fn main() -> Result<(), Box<dyn std::error::Error>> {
// some csv data with a header, where the first column is a unique id
let csv_left = "\
header1,header2,header3\n\
a,b,c";
let csv_right = "\
header1,header2,header3\n\
a,b,d";

let csv_diff = CsvByteDiff::new()?;

let mut diff_iterator = csv_diff.diff(
    Csv::with_reader(csv_left.as_bytes()),
    Csv::with_reader(csv_right.as_bytes()),
);

let diff_row_actual = diff_iterator
    .next()
    .ok_or("Expected a difference between the two CSVs, but got none".to_string())??;

let diff_row_expected = DiffByteRecord::Modify {
    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
    field_indices: vec![2],
};

assert_eq!(diff_row_actual, diff_row_expected);

Ok(())
# }
```
"##
)]
#[derive(Debug)]
pub struct CsvByteDiff<T: CsvHashTaskSpawner> {
    primary_key_columns: HashSet<usize>,
    duplicate_key_checks: DuplicateKeyChecks,
    // TODO: try to find a way to remove interior mutability in `diff` method
    hash_task_spawner: RefCell<Option<T>>,
}

#[cfg(feature = "rayon-threads")]
impl CsvByteDiff<CsvHashTaskSpawnerRayon> {
    pub fn new() -> Result<Self, CsvDiffNewError> {
        let mut instance = Self {
            primary_key_columns: HashSet::new(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: RefCell::new(Some(CsvHashTaskSpawnerRayon::with_thread_pool_owned(
                rayon::ThreadPoolBuilder::new().build()?,
            ))),
        };
        instance.primary_key_columns.insert(0);
        Ok(instance)
    }
}

impl<T> CsvByteDiff<T>
where
    T: CsvHashTaskSpawner,
{
    pub fn diff<R: Read + Send + 'static>(
        &self,
        mut csv_left: Csv<R>,
        mut csv_right: Csv<R>,
    ) -> DiffByteRecordsIterator {
        use crossbeam_channel::unbounded;

        let (sender_right, receiver) = bounded(MAX_QUEUED_ROWS / SEND_BATCH_SIZE);
        let sender_left = sender_right.clone();

        let (sender_csv_recycle, receiver_csv_recycle) = unbounded();

        let hts = self.hash_task_spawner.take();

        let (csv_reader_left, csv_reader_right) =
            (csv_left.csv_reader_mut(), csv_right.csv_reader_mut());
        let headers = (
            csv_reader_left
                .has_headers()
                .then(|| csv_reader_left.byte_headers().cloned()),
            csv_reader_right
                .has_headers()
                .then(|| csv_reader_right.byte_headers().cloned()),
        )
            .into();

        let (hash_task_spawner, receiver_diff_byte_record_iter) =
            // TODO: remove unwrap!!!
            hts.unwrap().spawn_hashing_tasks_and_send_result(
                CsvHashTaskSenderWithRecycleReceiver::new(
                    sender_left,
                    csv_left,
                    receiver_csv_recycle.clone()
                ),
                CsvHashTaskSenderWithRecycleReceiver::new(
                    sender_right,
                    csv_right,
                    receiver_csv_recycle
                ),
                CsvHashReceiverStreamComparer::new(receiver, sender_csv_recycle)
                    .headers(headers)
                    .duplicate_key_checks(self.duplicate_key_checks),
                self.primary_key_columns.clone(),
            );

        let mut hash_task_spawner_mut = self.hash_task_spawner.borrow_mut();
        *hash_task_spawner_mut = Some(hash_task_spawner);

        receiver_diff_byte_record_iter.recv().unwrap()
    }
}

/// Create a [`CsvByteDiff`](CsvByteDiff) with configuration options.
/// # Example: create a `CsvByteDiff`, where column 1 and column 3 are treated as a compound primary key.
#[cfg_attr(
    feature = "rayon-threads",
    doc = r##"
```
use csv_diff::{csv_diff::{CsvByteDiff, CsvByteDiffBuilder}, csv::Csv};
use csv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
use csv_diff::diff_result::DiffByteRecords;
use std::convert::TryInto;
# fn main() -> Result<(), Box<dyn std::error::Error>> {
// some csv data with a header, where the first column and third column represent a compound key
let csv_data_left = "\
    id,name,commit_sha\n\
    1,lemon,efae52\n\
    2,strawberry,a33411"; // this csv line is seen as "Deleted" and not "Modified"
                          // because "id" and "commit_sha" are different and both columns
                          // _together_ represent the primary key
let csv_data_right = "\
    id,name,commit_sha\n\
    1,lemon,efae52\n\
    2,strawberry,ddef23"; // this csv line is seen as "Added" and not "Modified",
                          // because "id" and "commit_sha" are different and both columns
                          // _together_ represent the primary key

let csv_byte_diff = CsvByteDiffBuilder::new()
    .primary_key_columns(vec![0usize, 2])
    .build()?;

let mut diff_byte_records: DiffByteRecords = csv_byte_diff
    .diff(
        Csv::with_reader(csv_data_left.as_bytes()),
        Csv::with_reader(csv_data_right.as_bytes()),
    )
    .try_to_diff_byte_records()?;

diff_byte_records.sort_by_line();

let diff_byte_rows = diff_byte_records.as_slice();

assert_eq!(
    diff_byte_rows,
    &[
        DiffByteRecord::Delete(ByteRecordLineInfo::new(
            csv::ByteRecord::from(vec!["2", "strawberry", "a33411"]),
            3
        ),),
        DiffByteRecord::Add(ByteRecordLineInfo::new(
            csv::ByteRecord::from(vec!["2", "strawberry", "ddef23"]),
            3
        ),)
    ]
);
Ok(())
# }
```
"##
)]
#[derive(Debug)]
#[cfg_attr(feature = "rayon-threads", derive(Default))]
pub struct CsvByteDiffBuilder<T: CsvHashTaskSpawner> {
    primary_key_columns: HashSet<usize>,
    duplicate_key_checks: DuplicateKeyChecks,
    #[cfg(feature = "rayon-threads")]
    hash_task_spawner: Option<CsvHashTaskSpawnerRayon>,
    #[cfg(feature = "rayon-threads")]
    _phantom: PhantomData<T>,
    #[cfg(not(feature = "rayon-threads"))]
    hash_task_spawner: T,
}

impl<T> CsvByteDiffBuilder<T>
where
    T: CsvHashTaskSpawner,
{
    #[cfg(not(feature = "rayon-threads"))]
    pub fn new<B>(csv_hash_task_spawner_builder: B) -> Self
    where
        B: CsvHashTaskSpawnerBuilder<T>,
    {
        Self {
            primary_key_columns: std::iter::once(0).collect(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: csv_hash_task_spawner_builder.build(),
        }
    }

    pub fn primary_key_columns(mut self, columns: impl IntoIterator<Item = usize>) -> Self {
        self.primary_key_columns = columns.into_iter().collect();
        self
    }

    /// Enables or disables duplicate primary key detection for one side.
    /// See [`DuplicateKeyCheck`].
    pub fn duplicate_key_check(mut self, side: Side, check: DuplicateKeyCheck) -> Self {
        self.duplicate_key_checks.set(side, check);
        self
    }

    #[cfg(not(feature = "rayon-threads"))]
    pub fn build(self) -> Result<CsvByteDiff<T>, CsvByteDiffBuilderError> {
        if !self.primary_key_columns.is_empty() {
            Ok(CsvByteDiff {
                primary_key_columns: self.primary_key_columns,
                duplicate_key_checks: self.duplicate_key_checks,
                hash_task_spawner: RefCell::new(Some(self.hash_task_spawner)),
            })
        } else {
            Err(CsvByteDiffBuilderError::NoPrimaryKeyColumns)
        }
    }
}

#[cfg(feature = "rayon-threads")]
impl CsvByteDiffBuilder<CsvHashTaskSpawnerRayon> {
    pub fn new() -> Self {
        Self {
            primary_key_columns: std::iter::once(0).collect(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: None,
            _phantom: PhantomData,
        }
    }

    pub fn rayon_thread_pool(mut self, thread_pool: Arc<rayon::ThreadPool>) -> Self {
        self.hash_task_spawner = Some(CsvHashTaskSpawnerRayon::with_thread_pool_arc(thread_pool));
        self
    }

    #[cfg(feature = "rayon-threads")]
    pub fn build(self) -> Result<CsvByteDiff<CsvHashTaskSpawnerRayon>, CsvByteDiffBuilderError> {
        if !self.primary_key_columns.is_empty() {
            Ok(CsvByteDiff {
                primary_key_columns: self.primary_key_columns,
                duplicate_key_checks: self.duplicate_key_checks,
                hash_task_spawner: match self.hash_task_spawner {
                    Some(x) => RefCell::new(Some(x)),
                    None => RefCell::new(Some(CsvHashTaskSpawnerRayon::with_thread_pool_owned(
                        rayon::ThreadPoolBuilder::new().build()?,
                    ))),
                },
            })
        } else {
            Err(CsvByteDiffBuilderError::NoPrimaryKeyColumns)
        }
    }
}

/// Compare two [CSVs](https://en.wikipedia.org/wiki/Comma-separated_values) eagerly with each other (for the lazy/iterator-based variant, see [`CsvByteDiff`](crate::csv_diff::CsvByteDiff)).
///
/// Use this instead of [`CsvByteDiff`](crate::csv_diff::CsvByteDiff), when your CSV data is a local reference and you don't own it.
///
/// This requires your CSV data to be [`Seek`]able. If it isn't `Seek`able out of the box, it might still auto implement
/// the trait [`CsvReadSeek`](crate::csv::CsvReadSeek) (see [`Csv::with_reader_seek`](crate::csv::Csv::with_reader_seek)).
/// If your CSV data can't be made `Seek`able, consider using [`CsvByteDiff`](crate::csv_diff::CsvByteDiff) instead.
///
/// `CsvByteDiffLocal` uses scoped threads internally for comparison.
/// By default, it uses [rayon's scoped threads within a rayon thread pool](https://docs.rs/rayon/1.5.0/rayon/struct.ThreadPool.html#method.scope).
/// See also [`rayon_thread_pool`](CsvByteDiffLocalBuilder::rayon_thread_pool) on [`CsvByteDiffLocalBuilder`](CsvByteDiffLocalBuilder)
/// for using an existing [rayon thread-pool](https://docs.rs/rayon/1.5.0/rayon/struct.ThreadPool.html)
/// when creating `CsvByteDiffLocal`.
///
/// # Example: create `CsvByteDiffLocal` with default values and compare two CSVs byte-wise eagerly
#[cfg_attr(
    feature = "rayon-threads",
    doc = r##"
```
use csv_diff::{csv_diff::CsvByteDiffLocal, csv::Csv};
use csv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
use std::collections::HashSet;
use std::iter::FromIterator;
# fn main() -> Result<(), Box<dyn std::error::Error>> {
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
# }
```
"##
)]
#[derive(Debug)]
pub struct CsvByteDiffLocal<T: CsvHashTaskSpawnerLocal> {
    primary_key_columns: HashSet<usize>,
    duplicate_key_checks: DuplicateKeyChecks,
    hash_task_spawner: T,
}

/// Create a [`CsvByteDiffLocal`](CsvByteDiffLocal) with configuration options.
/// # Example: create a `CsvByteDiffLocal`, where column 1 and column 3 are treated as a compound primary key.
#[cfg_attr(
    feature = "rayon-threads",
    doc = r##"
```
use csv_diff::{csv_diff::{CsvByteDiffLocal, CsvByteDiffLocalBuilder}, csv::Csv};
use csv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
use std::collections::HashSet;
use std::iter::FromIterator;
# fn main() -> Result<(), Box<dyn std::error::Error>> {
// some csv data with a header, where the first column and third column represent a compound key
let csv_data_left = "\
                    id,name,commit_sha\n\
                    1,lemon,efae52\n\
                    2,strawberry,a33411"; // this csv line is seen as "Deleted" and not "Modified"
                                          // because "id" and "commit_sha" are different and both columns
                                          // _together_ represent the primary key
let csv_data_right = "\
                    id,name,commit_sha\n\
                    1,lemon,efae52\n\
                    2,strawberry,ddef23"; // this csv line is seen as "Added" and not "Modified",
                                          // because "id" and "commit_sha" are different and both columns
                                          // _together_ represent the primary key

let csv_byte_diff = CsvByteDiffLocalBuilder::new()
    .primary_key_columns(vec![0usize, 2])
    .build()?;

let mut diff_byte_records = csv_byte_diff.diff(
    Csv::with_reader_seek(csv_data_left.as_bytes()),
    Csv::with_reader_seek(csv_data_right.as_bytes()),
)?;

diff_byte_records.sort_by_line();

let diff_byte_rows = diff_byte_records.as_slice();

assert_eq!(
    diff_byte_rows,
    &[
        DiffByteRecord::Delete(ByteRecordLineInfo::new(
            csv::ByteRecord::from(vec!["2", "strawberry", "a33411"]),
            3
        ),),
        DiffByteRecord::Add(ByteRecordLineInfo::new(
            csv::ByteRecord::from(vec!["2", "strawberry", "ddef23"]),
            3
        ),)
    ]
);
Ok(())
# }
```
"##
)]
#[derive(Debug)]
#[cfg_attr(feature = "rayon-threads", derive(Default))]
pub struct CsvByteDiffLocalBuilder<'tp, T: CsvHashTaskSpawnerLocal> {
    primary_key_columns: HashSet<usize>,
    duplicate_key_checks: DuplicateKeyChecks,
    #[cfg(feature = "rayon-threads")]
    hash_task_spawner: Option<CsvHashTaskSpawnerLocalRayon<'tp>>,
    #[cfg(feature = "rayon-threads")]
    _phantom: PhantomData<T>,
    #[cfg(not(feature = "rayon-threads"))]
    _phantom: PhantomData<&'tp T>,
    #[cfg(not(feature = "rayon-threads"))]
    hash_task_spawner: T,
}

impl<'tp, T> CsvByteDiffLocalBuilder<'tp, T>
where
    T: CsvHashTaskSpawnerLocal,
{
    #[cfg(not(feature = "rayon-threads"))]
    pub fn new<B>(csv_hash_task_spawner_builder: B) -> Self
    where
        B: CsvHashTaskSpawnerLocalBuilder<T>,
    {
        Self {
            primary_key_columns: std::iter::once(0).collect(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: csv_hash_task_spawner_builder.build(),
            _phantom: PhantomData,
        }
    }

    pub fn primary_key_columns(mut self, columns: impl IntoIterator<Item = usize>) -> Self {
        self.primary_key_columns = columns.into_iter().collect();
        self
    }

    /// Enables or disables duplicate primary key detection for one side.
    /// See [`DuplicateKeyCheck`].
    pub fn duplicate_key_check(mut self, side: Side, check: DuplicateKeyCheck) -> Self {
        self.duplicate_key_checks.set(side, check);
        self
    }

    #[cfg(not(feature = "rayon-threads"))]
    pub fn build(self) -> Result<CsvByteDiffLocal<T>, CsvByteDiffBuilderError> {
        if !self.primary_key_columns.is_empty() {
            Ok(CsvByteDiffLocal {
                primary_key_columns: self.primary_key_columns,
                duplicate_key_checks: self.duplicate_key_checks,
                hash_task_spawner: self.hash_task_spawner,
            })
        } else {
            Err(CsvByteDiffBuilderError::NoPrimaryKeyColumns)
        }
    }
}

#[cfg(feature = "rayon-threads")]
impl<'tp> CsvByteDiffLocalBuilder<'tp, CsvHashTaskSpawnerLocalRayon<'tp>> {
    pub fn new() -> Self {
        Self {
            primary_key_columns: std::iter::once(0).collect(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: None,
            _phantom: PhantomData,
        }
    }

    pub fn rayon_thread_pool(mut self, thread_pool: &'tp rayon::ThreadPool) -> Self {
        self.hash_task_spawner =
            Some(CsvHashTaskSpawnerLocalBuilderRayon::new(thread_pool).build());
        self
    }

    #[cfg(feature = "rayon-threads")]
    pub fn build(
        self,
    ) -> Result<CsvByteDiffLocal<CsvHashTaskSpawnerLocalRayon<'tp>>, CsvByteDiffBuilderError> {
        if !self.primary_key_columns.is_empty() {
            Ok(CsvByteDiffLocal {
                primary_key_columns: self.primary_key_columns,
                duplicate_key_checks: self.duplicate_key_checks,
                hash_task_spawner: match self.hash_task_spawner {
                    Some(x) => x,
                    None => CsvHashTaskSpawnerLocalRayon::new(RayonScope::with_thread_pool_owned(
                        rayon::ThreadPoolBuilder::new().build()?,
                    )),
                },
            })
        } else {
            Err(CsvByteDiffBuilderError::NoPrimaryKeyColumns)
        }
    }
}

/// Duplicate primary key detection for one side of a diff.
///
/// When enabled, the 128-bit hash of every primary key of that side is kept in memory for
/// the whole diff, and a repeated key yields [`CsvDiffError::DuplicateKey`]. Measured at
/// 5M records per side, that is about 52 bytes per record without a capacity hint and
/// about 28 with one, and the streaming diff took about 25% longer with both sides
/// checked. Without detection, duplicate keys are not detected and make the diff result
/// unreliable.
///
/// With the streaming API, some diff records may be yielded before the error.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DuplicateKeyCheck {
    #[default]
    Off,
    /// `capacity_hint` is the expected number of records on that side, if known. It pre-sizes
    /// the key set, which lowers peak memory (it is not faster). A hint that can't be
    /// allocated is ignored.
    On { capacity_hint: Option<usize> },
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DuplicateKeyChecks {
    pub(crate) left: DuplicateKeyCheck,
    pub(crate) right: DuplicateKeyCheck,
}

impl DuplicateKeyChecks {
    fn set(&mut self, side: Side, check: DuplicateKeyCheck) {
        match side {
            Side::Left => self.left = check,
            Side::Right => self.right = check,
        }
    }

    fn apply<R>(&self, csv_left: &mut Csv<R>, csv_right: &mut Csv<R>) {
        csv_left.duplicate_key_check = self.left;
        csv_right.duplicate_key_check = self.right;
    }
}

#[derive(Debug, Error)]
pub enum CsvByteDiffBuilderError {
    #[error("No primary key columns have been specified. You need to provide at least one column index.")]
    NoPrimaryKeyColumns,
    #[cfg(feature = "rayon-threads")]
    #[error("An error occured when trying to build the rayon thread pool.")]
    ThreadPoolBuildError(#[from] rayon::ThreadPoolBuildError),
}

#[derive(Debug, Error)]
#[cfg(feature = "rayon-threads")]
pub enum CsvDiffNewError {
    #[error("An error occured when trying to build the rayon thread pool.")]
    ThreadPoolBuildError(#[from] rayon::ThreadPoolBuildError),
}

#[cfg(feature = "rayon-threads")]
impl CsvByteDiffLocal<CsvHashTaskSpawnerLocalRayon<'_>> {
    /// Constructs a new `CsvByteDiffLocal<CsvHashTaskSpawnerRayon<'_>>` with a default configuration.
    /// The values in the first column of each CSV will be declared as the primary key, in order
    /// to match the CSV records against each other.
    /// During the construction, a new [rayon thread-pool](https://docs.rs/rayon/1.5.0/rayon/struct.ThreadPool.html)
    /// is created, which will be used later during the [comparison of CSVs](CsvByteDiffLocal::diff).
    ///
    /// If you need to have more control over the configuration of `CsvByteDiffLocal<CsvHashTaskSpawnerRayon<'_>>`,
    /// consider using a [`CsvByteDiffLocalBuilder`](CsvByteDiffLocalBuilder) instead.
    pub fn new() -> Result<Self, CsvDiffNewError> {
        let mut instance = Self {
            primary_key_columns: HashSet::new(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: CsvHashTaskSpawnerLocalRayon::new(
                RayonScope::with_thread_pool_owned(rayon::ThreadPoolBuilder::new().build()?),
            ),
        };
        instance.primary_key_columns.insert(0);
        Ok(instance)
    }
}

#[cfg(feature = "crossbeam-threads")]
impl CsvByteDiffLocal<CsvHashTaskSpawnerLocalCrossbeam> {
    pub fn new() -> Self {
        let mut instance = Self {
            primary_key_columns: HashSet::new(),
            duplicate_key_checks: DuplicateKeyChecks::default(),
            hash_task_spawner: CsvHashTaskSpawnerLocalCrossbeam::new(CrossbeamScope::new()),
        };
        instance.primary_key_columns.insert(0);
        instance
    }
}

#[cfg(feature = "crossbeam-threads")]
impl Default for CsvByteDiffLocal<CsvHashTaskSpawnerLocalCrossbeam> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> CsvByteDiffLocal<T>
where
    T: CsvHashTaskSpawnerLocal,
{
    /// Compares `csv_left` with `csv_right` and returns a [`Result`](crate::Result) with the [CSV byte records](crate::diff_result::DiffByteRecords) that are different.
    ///
    /// [`Csv<R>`](Csv<R>) is a wrapper around a CSV reader with some configuration options.
    ///
    /// # Example
    #[cfg_attr(
        feature = "rayon-threads",
        doc = r##"
    use csv_diff::{csv_diff::CsvByteDiffLocal, csv::Csv};
    use csv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
    use std::collections::HashSet;
    use std::iter::FromIterator;
    # fn main() -> Result<(), Box<dyn std::error::Error>> {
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
    # }
    "##
    )]
    pub fn diff<R: Read + Seek + Send>(
        &self,
        mut csv_left: Csv<R>,
        mut csv_right: Csv<R>,
    ) -> Result<DiffByteRecords, CsvDiffError> {
        use crossbeam_channel::unbounded;

        self.duplicate_key_checks
            .apply(&mut csv_left, &mut csv_right);

        let (sender_total_lines_right, receiver_total_lines_right) = bounded(1);
        let (sender_total_lines_left, receiver_total_lines_left) = bounded(1);
        let (sender_csv_reader_right, receiver_csv_reader_right) = bounded(1);
        let (sender_csv_reader_left, receiver_csv_reader_left) = bounded(1);
        let (sender_right, receiver) = unbounded();
        let sender_left = sender_right.clone();

        self.hash_task_spawner.spawn_hashing_tasks_and_send_result(
            CsvHashTaskLineSenders::new(
                sender_left,
                sender_total_lines_left,
                sender_csv_reader_left,
                csv_left,
            ),
            CsvHashTaskLineSenders::new(
                sender_right,
                sender_total_lines_right,
                sender_csv_reader_right,
                csv_right,
            ),
            &self.primary_key_columns,
        );

        self.recv_hashes_and_compare(
            receiver_total_lines_left,
            receiver_total_lines_right,
            receiver_csv_reader_left,
            receiver_csv_reader_right,
            receiver,
        )
    }

    fn recv_hashes_and_compare<R>(
        &self,
        receiver_total_lines_left: Receiver<u64>,
        receiver_total_lines_right: Receiver<u64>,
        receiver_csv_reader_left: Receiver<Result<Reader<R>, ParseError>>,
        receiver_csv_reader_right: Receiver<Result<Reader<R>, ParseError>>,
        receiver: Receiver<Vec<CsvLeftRightParseResult<RecordHashWithPosition>>>,
    ) -> Result<DiffByteRecords, CsvDiffError>
    where
        R: Read + Seek + Send,
    {
        let (total_lines_right, total_lines_left) = (
            receiver_total_lines_right.recv().unwrap_or_default(),
            receiver_total_lines_left.recv().unwrap_or_default(),
        );
        let (csv_reader_right_for_diff_seek, csv_reader_left_for_diff_seek) = (
            receiver_csv_reader_right
                .recv()
                .unwrap()
                .map_err(|e| e.with_side(Side::Right))?,
            receiver_csv_reader_left
                .recv()
                .unwrap()
                .map_err(|e| e.with_side(Side::Left))?,
        );
        let max_capacity_for_hash_map_right =
            if total_lines_right / 100 < total_lines_right && total_lines_right / 100 == 0 {
                total_lines_right
            } else {
                total_lines_right / 100
            } as usize;
        let max_capacity_for_hash_map_left =
            if total_lines_left / 100 < total_lines_left && total_lines_left / 100 == 0 {
                total_lines_left
            } else {
                total_lines_left / 100
            } as usize;

        let mut csv_hash_comparer = CsvHashComparer::with_capacity_and_reader(
            max_capacity_for_hash_map_left,
            max_capacity_for_hash_map_right,
            csv_reader_left_for_diff_seek,
            csv_reader_right_for_diff_seek,
        );
        Ok(
            csv_hash_comparer
                .compare_csv_left_right_parse_result(receiver.into_iter().flatten())?,
        )
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    #[cfg(feature = "rayon-threads")]
    use crate::csv::CsvReaderBuilderExt;
    use crate::diff_result::DiffByteRecords;
    use crate::diff_row::{ByteRecordLineInfo, DiffByteRecord};
    use pretty_assertions::assert_eq;
    use std::error::Error;

    #[cfg(feature = "rayon-threads")]
    fn csv_error_kind(err: CsvDiffError) -> csv::ErrorKind {
        match err {
            CsvDiffError::Csv(e) => e.into_kind(),
            e => panic!("expected a csv error, got {e:?}"),
        }
    }

    #[cfg(feature = "rayon-threads")]
    fn csv_diff_local_with_sorting<T: CsvHashTaskSpawnerLocal, R: Read + Seek + Send>(
        csv_left: Csv<R>,
        csv_right: Csv<R>,
        mut expected: DiffByteRecords,
        csv_diff: CsvByteDiffLocal<T>,
    ) -> Result<(), Box<dyn Error>> {
        let mut diff_res_actual = csv_diff.diff(csv_left, csv_right)?;

        diff_res_actual.sort_by_line();
        expected.sort_by_line();

        assert_eq!(diff_res_actual, expected, "csv_diff_local failed");

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    fn csv_diff_with_sorting<T: CsvHashTaskSpawner, R: Read + Send + 'static>(
        csv_left: Csv<R>,
        csv_right: Csv<R>,
        mut expected: DiffByteRecords,
        csv_diff: CsvByteDiff<T>,
    ) -> Result<(), Box<dyn Error>> {
        let diff_iter = csv_diff.diff(csv_left, csv_right);

        let mut actual = diff_iter.try_to_diff_byte_records()?;
        actual.sort_by_line();
        expected.sort_by_line();

        assert_eq!(actual, expected, "csv_diff failed");
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_empty_headers_flag_true_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "";
        let csv_right = "";
        let expected = DiffByteRecords::new(
            vec![],
            (Some(csv::ByteRecord::new()), Some(csv::ByteRecord::new())).into(),
            Some(0),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_empty_headers_flag_false_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "";
        let csv_right = "";

        let diff_res_actual = CsvByteDiffLocal::new()?
            .diff(
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_left.as_bytes())
                    .into(),
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_right.as_bytes())
                    .into(),
            )
            .unwrap();
        let diff_res_expected = DiffByteRecords::new(vec![], (None, None).into(), None);

        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_empty_with_header_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "header1,header2,header3";
        let csv_right = "header1,header2,header3";

        let expected = DiffByteRecords::new(
            vec![],
            (
                Some(Vec::from_iter(csv_left.split(",")).into()),
                Some(Vec::from_iter(csv_left.split(",")).into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c";

        let expected = DiffByteRecords::new(
            vec![],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_no_header_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        a,b,c";
        let csv_right = "\
                        a,b,c";

        let diff_res_actual = CsvByteDiffLocal::new()?
            .diff(
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_left.as_bytes())
                    .into(),
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_right.as_bytes())
                    .into(),
            )
            .unwrap();
        let diff_res_expected = DiffByteRecords::new(vec![], (None, None).into(), Some(3));

        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_both_empty_but_one_has_header_and_the_other_has_none_both_with_correct_header_flag_no_diff(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3";
        let csv_right = "";

        let diff_res_actual = CsvByteDiffLocal::new()?
            .diff(
                csv::ReaderBuilder::new()
                    .has_headers(true)
                    .from_reader_seek(csv_left.as_bytes())
                    .into(),
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_right.as_bytes())
                    .into(),
            )
            .unwrap();
        let diff_res_expected = DiffByteRecords::new(
            vec![],
            (Some(vec!["header1", "header2", "header3"].into()), None).into(),
            Some(3),
        );

        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_both_empty_but_one_has_header_and_the_other_has_none_both_with_header_flag_true_no_diff(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3";
        let csv_right = "";

        let expected = DiffByteRecords::new(
            vec![],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(csv::ByteRecord::new()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_crazy_characters_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        ༼,౪,༽";
        let csv_right = "\
                        header1,header2,header3\n\
                        ༼,౪,༽";

        let expected = DiffByteRecords::new(
            vec![],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_one_has_headers_one_does_not_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        a,b,c";

        let diff_res_actual = CsvByteDiffLocal::new()?
            .diff(
                csv::ReaderBuilder::new()
                    .has_headers(true)
                    .from_reader_seek(csv_left.as_bytes())
                    .into(),
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_right.as_bytes())
                    .into(),
            )
            .unwrap();
        let diff_res_expected = DiffByteRecords::new(
            vec![],
            (Some(vec!["header1", "header2", "header3"].into()), None).into(),
            Some(3),
        );

        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_crazy_characters_modified() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        ༼,౪,༽";
        let csv_right = "\
                        header1,header2,header3\n\
                        ༼,౪,༼";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["༼", "౪", "༽"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["༼", "౪", "༼"]), 2),
                field_indices: vec![2],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_added_one_line() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        ";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["a", "b", "c"]),
                2,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_one_with_header_and_one_not_added_one_line() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        ";
        let csv_right = "\
                        a,b,c";

        let diff_res_actual = CsvByteDiffLocal::new()?
            .diff(
                csv::ReaderBuilder::new()
                    .has_headers(true)
                    .from_reader_seek(csv_left.as_bytes())
                    .into(),
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_right.as_bytes())
                    .into(),
            )
            .unwrap();
        let diff_res_expected = DiffByteRecords::new(
            vec![DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["a", "b", "c"]),
                1,
            ))],
            (Some(vec!["header1", "header2", "header3"].into()), None).into(),
            Some(3),
        );

        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_deleted_one_line() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        ";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["a", "b", "c"]),
                2,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_one_with_header_and_one_not_deleted_one_line() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        ";

        let diff_res_actual = CsvByteDiffLocal::new()?
            .diff(
                csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader_seek(csv_left.as_bytes())
                    .into(),
                csv::ReaderBuilder::new()
                    .has_headers(true)
                    .from_reader_seek(csv_right.as_bytes())
                    .into(),
            )
            .unwrap();
        let diff_res_expected = DiffByteRecords::new(
            vec![DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["a", "b", "c"]),
                1,
            ))],
            (None, Some(vec!["header1", "header2", "header3"].into())).into(),
            Some(3),
        );

        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_modified_one_field() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
                field_indices: vec![2],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_modified_all_fields() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,c,d";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "c", "d"]), 2),
                field_indices: vec![1, 2],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_one_line_with_header_modified_all_fields_long() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3,header4,header5,header6,header7,header8\n\
                        a,b,c,d,e,f,g,h";
        let csv_right = "\
                        header1,header2,header3,header4,header5,header6,header7,header8\n\
                        a,c,d,e,f,g,h,i";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["a", "b", "c", "d", "e", "f", "g", "h"]),
                    2,
                ),
                add: ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["a", "c", "d", "e", "f", "g", "h", "i"]),
                    2,
                ),
                field_indices: vec![1, 2, 3, 4, 5, 6, 7],
            }],
            (
                Some(
                    vec![
                        "header1", "header2", "header3", "header4", "header5", "header6",
                        "header7", "header8",
                    ]
                    .into(),
                ),
                Some(
                    vec![
                        "header1", "header2", "header3", "header4", "header5", "header6",
                        "header7", "header8",
                    ]
                    .into(),
                ),
            )
                .into(),
            Some(8),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected,
            CsvByteDiffLocal::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_different_order_no_diff() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        d,e,f\n\
                        a,b,c";

        let expected = DiffByteRecords::new(
            vec![],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_one_line_at_start() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        x,y,z\n\
                        a,b,c\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["x", "y", "z"]),
                2,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_one_line_at_middle() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        x,y,z\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["x", "y", "z"]),
                3,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_one_line_at_end() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["x", "y", "z"]),
                4,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_deleted_one_line_at_start() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        x,y,z\n\
                        a,b,c\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["x", "y", "z"]),
                2,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_deleted_one_line_at_middle() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        x,y,z\n\
                        d,e,f";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["x", "y", "z"]),
                3,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_deleted_one_line_at_end() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["x", "y", "z"]),
                4,
            ))],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_one_line_at_start() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,x,c\n\
                        d,e,f\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "x", "c"]), 2),
                field_indices: vec![1],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_one_line_at_start_different_order(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        d,e,f\n\
                        a,x,c\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "x", "c"]), 3),
                field_indices: vec![1],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_one_line_at_middle() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,x,f\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["d", "e", "f"]), 3),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["d", "x", "f"]), 3),
                field_indices: vec![1],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_one_line_at_middle_different_order(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        d,x,f\n\
                        a,b,c\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["d", "e", "f"]), 3),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["d", "x", "f"]), 2),
                field_indices: vec![1],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_one_line_at_end() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,x,z";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["x", "y", "z"]), 4),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["x", "x", "z"]), 4),
                field_indices: vec![1],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_one_line_at_end_different_order(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        x,x,z\n\
                        a,b,c\n\
                        d,e,f";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["x", "y", "z"]), 4),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["x", "x", "z"]), 2),
                field_indices: vec![1],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_and_deleted_same_lines() -> Result<(), Box<dyn Error>>
    {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        g,h,i\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    3,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_and_deleted_different_lines(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        x,y,z\n\
                        g,h,i";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    4,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_modified_and_deleted() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        g,h,i\n\
                        a,b,d\n\
                        x,y,z";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 3),
                    field_indices: vec![2],
                },
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    2,
                )),
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_different_delimiters_with_header_added_modified_and_deleted(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        x,y,z";
        let csv_right = "\
                        header1;header2;header3\n\
                        g;h;i\n\
                        a;b;d\n\
                        x;y;z";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 3),
                    field_indices: vec![2],
                },
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    2,
                )),
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            csv::ReaderBuilder::new()
                .has_headers(true)
                .from_reader_seek(csv_left.as_bytes())
                .into(),
            csv::ReaderBuilder::new()
                .has_headers(true)
                .delimiter(b';')
                .from_reader_seek(csv_right.as_bytes())
                .into(),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            csv::ReaderBuilder::new()
                .has_headers(true)
                .from_reader(csv_left.as_bytes())
                .into(),
            csv::ReaderBuilder::new()
                .has_headers(true)
                .delimiter(b';')
                .from_reader(csv_right.as_bytes())
                .into(),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_at_end_added_at_end() -> Result<(), Box<dyn Error>>
    {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        x,y,z";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        x,y,a\n\
                        g,h,i";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["x", "y", "z"]), 3),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["x", "y", "a"]), 3),
                    field_indices: vec![2],
                },
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    4,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_multiple() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i\n\
                        j,k,l\n\
                        m,n,o";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["j", "k", "l"]),
                    5,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["m", "n", "o"]),
                    6,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_deleted_multiple() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,c";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    4,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_modified_multiple() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,x\n\
                        d,e,f\n\
                        g,h,x";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "x"]), 2),
                    field_indices: vec![2],
                },
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["g", "h", "i"]), 4),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["g", "h", "x"]), 4),
                    field_indices: vec![2],
                },
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_added_modified_deleted_multiple(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i\n\
                        j,k,l\n\
                        m,n,o";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,x\n\
                        p,q,r\n\
                        m,n,o\n\
                        x,y,z\n\
                        j,k,x\n";

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "x"]), 2),
                    field_indices: vec![2],
                },
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["p", "q", "r"]),
                    3,
                )),
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["g", "h", "i"]),
                    4,
                )),
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["j", "k", "l"]), 5),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["j", "k", "x"]), 6),
                    field_indices: vec![2],
                },
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["x", "y", "z"]),
                    5,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn builder_without_primary_key_columns_is_no_primary_key_columns_err(
    ) -> Result<(), Box<dyn Error>> {
        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let expected = CsvByteDiffBuilderError::NoPrimaryKeyColumns;
        let actual = CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&thread_pool)
            .primary_key_columns(std::iter::empty())
            .build();

        assert!(actual.is_err());
        assert!(matches!(
            actual,
            Err(CsvByteDiffBuilderError::NoPrimaryKeyColumns)
        ));
        assert_eq!(expected.to_string(), "No primary key columns have been specified. You need to provide at least one column index.");
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn builder_without_specified_primary_key_columns_is_ok() -> Result<(), Box<dyn Error>> {
        // it is ok, because it gets a sensible default value
        assert!(CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&rayon::ThreadPoolBuilder::new().build()?)
            .build()
            .is_ok());
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_created_with_existing_thread_pool_works() -> Result<(), Box<dyn Error>> {
        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff_local = CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&thread_pool)
            .build()?;

        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
                field_indices: vec![2],
            }],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected,
            csv_diff_local,
        )

        // TODO: also create a builder for `CsvByteDiff`, so that we can test the following
        // csv_diff_with_sorting(
        // Csv::with_reader(csv_left.as_bytes()),
        // Csv::with_reader(csv_right.as_bytes()), expected, csv_diff)?
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_multiple_lines_with_header_combined_key_added_deleted_modified(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i\n\
                        m,n,o";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,x\n\
                        g,h,i\n\
                        d,f,f\n\
                        m,n,o";

        let thread_pool = &rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(thread_pool)
            .primary_key_columns(vec![0, 1])
            .build()?;

        let expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "x"]), 2),
                    field_indices: vec![2],
                },
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "f", "f"]),
                    4,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left),
            Csv::with_reader_seek(csv_right),
            expected,
            csv_diff,
        )

        // TODO: also create a builder for `CsvByteDiff`, so that we can test the following
        // csv_diff_with_sorting(
        // Csv::with_reader(csv_left.as_bytes()),
        // Csv::with_reader(csv_right.as_bytes()), expected, csv_diff)?
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_local_one_line_with_header_error_left_has_different_num_of_fields(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3,header4\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";

        let diff_res_actual = CsvByteDiffLocal::new()?.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        );

        let err_kind = diff_res_actual.map_err(csv_error_kind);
        let mut pos_expected = csv::Position::new();
        let pos_expected = pos_expected.set_byte(32).set_line(2).set_record(1);
        match err_kind {
            Err(csv::ErrorKind::UnequalLengths {
                pos: Some(pos),
                expected_len,
                len,
            }) => {
                assert_eq!(pos, *pos_expected);
                assert_eq!(expected_len, 4);
                assert_eq!(len, 3);
            }
            res => panic!("match mismatch: got {:#?}", res),
        }
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_streaming_one_line_with_header_error_left_has_different_num_of_fields(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3,header4\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";

        let diff_res_actual = CsvByteDiff::new()?.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let diff_res_vec: crate::Result<Vec<_>> = diff_res_actual.collect();

        let err_kind = diff_res_vec.map_err(csv_error_kind);
        let mut pos_expected = csv::Position::new();
        let pos_expected = pos_expected.set_byte(32).set_line(2).set_record(1);
        match err_kind {
            Err(csv::ErrorKind::UnequalLengths {
                pos: Some(pos),
                expected_len,
                len,
            }) => {
                assert_eq!(pos, *pos_expected);
                assert_eq!(expected_len, 4);
                assert_eq!(len, 3);
            }
            res => panic!("match mismatch: got {:#?}", res),
        }
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_local_one_line_with_header_error_right_has_different_num_of_fields(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3,header4\n\
                        a,b,d";

        let diff_res_actual = CsvByteDiffLocal::new()?.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        );

        let err_kind = diff_res_actual.map_err(csv_error_kind);
        let mut pos_expected = csv::Position::new();
        let pos_expected = pos_expected.set_byte(32).set_line(2).set_record(1);
        match err_kind {
            Err(csv::ErrorKind::UnequalLengths {
                pos: Some(pos),
                expected_len,
                len,
            }) => {
                assert_eq!(pos, *pos_expected);
                assert_eq!(expected_len, 4);
                assert_eq!(len, 3);
            }
            res => panic!("match mismatch: got {:#?}", res),
        }
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_streaming_one_line_with_header_error_right_has_different_num_of_fields(
    ) -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3,header4\n\
                        a,b,d";

        let diff_res_actual = CsvByteDiff::new()?.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        );

        let diff_res_vec: crate::Result<Vec<_>> = diff_res_actual.collect();

        let err_kind = diff_res_vec.map_err(csv_error_kind);
        let mut pos_expected = csv::Position::new();
        let pos_expected = pos_expected.set_byte(32).set_line(2).set_record(1);
        match err_kind {
            Err(csv::ErrorKind::UnequalLengths {
                pos: Some(pos),
                expected_len,
                len,
            }) => {
                assert_eq!(pos, *pos_expected);
                assert_eq!(expected_len, 4);
                assert_eq!(len, 3);
            }
            res => panic!("match mismatch: got {:#?}", res),
        }
        Ok(())
    }

    #[cfg(feature = "crossbeam-threads")]
    #[test]
    // TODO: we should write a macro, so that we can reuse test code for both "rayon" and "crossbeam-threads"
    fn diff_crossbeam_multiple_lines_with_header_combined_key_added_deleted_modified(
    ) -> Result<(), CsvByteDiffBuilderError> {
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i\n\
                        m,n,o";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,x\n\
                        g,h,i\n\
                        d,f,f\n\
                        m,n,o";

        let mut diff_res_actual = CsvByteDiffLocalBuilder::<CsvHashTaskSpawnerLocalCrossbeam>::new(
            crate::csv_hash_task_spawner::CsvHashTaskSpawnerLocalBuilderCrossbeam::new(),
        )
        .primary_key_columns(vec![0, 1])
        .build()?
        .diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        )
        .unwrap();
        let mut diff_res_expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "x"]), 2),
                    field_indices: vec![2],
                },
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "f", "f"]),
                    4,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        diff_res_actual.sort_by_line();
        diff_res_expected.sort_by_line();
        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    #[cfg(not(feature = "rayon-threads"))]
    #[test]
    // TODO: we should write a macro, so that we can reuse test code for both "rayon" and "crossbeam-threads"
    fn diff_streaming_std_threads_multiple_lines_with_header_combined_key_added_deleted_modified(
    ) -> Result<(), Box<dyn Error>> {
        use crate::csv_hash_task_spawner::{
            CsvHashTaskSpawnerBuilderStdThreads, CsvHashTaskSpawnerStdThreads,
        };

        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c\n\
                        d,e,f\n\
                        g,h,i\n\
                        m,n,o";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,x\n\
                        g,h,i\n\
                        d,f,f\n\
                        m,n,o";

        let diff_res_iter = CsvByteDiffBuilder::<CsvHashTaskSpawnerStdThreads>::new(
            CsvHashTaskSpawnerBuilderStdThreads::new(),
        )
        .primary_key_columns(vec![0, 1])
        .build()?
        .diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        );

        let mut diff_res_actual: DiffByteRecords = diff_res_iter.try_to_diff_byte_records()?;

        let mut diff_res_expected = DiffByteRecords::new(
            vec![
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                    add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "x"]), 2),
                    field_indices: vec![2],
                },
                DiffByteRecord::Delete(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "e", "f"]),
                    3,
                )),
                DiffByteRecord::Add(ByteRecordLineInfo::new(
                    csv::ByteRecord::from(vec!["d", "f", "f"]),
                    4,
                )),
            ],
            (
                Some(vec!["header1", "header2", "header3"].into()),
                Some(vec!["header1", "header2", "header3"].into()),
            )
                .into(),
            Some(3),
        );

        diff_res_actual.sort_by_line();
        diff_res_expected.sort_by_line();
        assert_eq!(diff_res_actual, diff_res_expected);
        Ok(())
    }

    // `1,23` and `12,3` have identical concatenated field bytes (`map123`),
    // so a hash that ignores field boundaries reports no difference.
    #[cfg(feature = "rayon-threads")]
    #[test]
    fn diff_shifted_field_boundary_is_modify() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        custom_id,texts,files\n\
                        map,1,23\n\
                        label,0,1";
        let csv_right = "\
                        custom_id,texts,files\n\
                        label,0,1\n\
                        map,12,3";

        let expected = DiffByteRecords::new(
            vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["map", "1", "23"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["map", "12", "3"]), 3),
                field_indices: vec![1, 2],
            }],
            (
                Some(vec!["custom_id", "texts", "files"].into()),
                Some(vec!["custom_id", "texts", "files"].into()),
            )
                .into(),
            Some(3),
        );

        csv_diff_local_with_sorting(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
            expected.clone(),
            CsvByteDiffLocal::new()?,
        )?;

        csv_diff_with_sorting(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
            expected,
            CsvByteDiff::new()?,
        )
    }
}
