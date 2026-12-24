#[cfg(test)]
mod integration_test {
    use pretty_assertions::assert_eq;
    use qsv_diff::csv::Csv;
    #[cfg(not(feature = "rayon-threads"))]
    use qsv_diff::csv_hash_task_spawner::{
        CsvHashTaskSpawnerBuilderStdThreads, CsvHashTaskSpawnerStdThreads,
    };
    #[cfg(not(feature = "rayon-threads"))]
    use qsv_diff::diff_result::DiffByteRecords;
    use qsv_diff::diff_result::DiffByteRecordsIterator;
    use qsv_diff::diff_row::{ByteRecordLineInfo, DiffByteRecord};
    #[cfg(feature = "rayon-threads")]
    use qsv_diff::{csv_diff::DuplicateKeyCheck, CsvDiffError, Side};
    use std::{error::Error, io::Cursor};

    /// Reads normally until the first seek, i.e. until records are re-read.
    struct ChangesBeforeReread {
        inner: Cursor<Vec<u8>>,
        on_seek: fn(&mut Vec<u8>) -> std::io::Result<()>,
    }

    impl std::io::Read for ChangesBeforeReread {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.inner.read(buf)
        }
    }

    impl std::io::Seek for ChangesBeforeReread {
        fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
            (self.on_seek)(self.inner.get_mut())?;
            self.inner.seek(pos)
        }
    }

    fn assert_reread_fails(
        on_seek: fn(&mut Vec<u8>) -> std::io::Result<()>,
        expected: std::io::ErrorKind,
    ) -> Result<(), Box<dyn Error>> {
        // deleted, added and modified rows are re-read in different places,
        // and without headers the first rows are re-read to get the column count
        for (has_headers, left, right) in [
            (true, "h1,h2\na,1\nb,2\n", "h1,h2\na,1\n"),
            (true, "h1,h2\na,1\n", "h1,h2\na,1\nb,2\n"),
            (true, "h1,h2\na,1\nb,2\n", "h1,h2\na,1\nb,3\n"),
            (false, "a,1\nb,2\n", "a,1\nb,2\n"),
        ] {
            let csv = |data: &str| -> Csv<ChangesBeforeReread> {
                csv::ReaderBuilder::new()
                    .has_headers(has_headers)
                    .from_reader(ChangesBeforeReread {
                        inner: Cursor::new(data.as_bytes().to_vec()),
                        on_seek,
                    })
                    .into()
            };
            #[cfg(feature = "rayon-threads")]
            let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new()?;
            #[cfg(not(feature = "rayon-threads"))]
            let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new();

            match csv_diff.diff(csv(left), csv(right)) {
                Err(qsv_diff::CsvDiffError::Csv(e)) => match e.kind() {
                    csv::ErrorKind::Io(e) => assert_eq!(e.kind(), expected),
                    other => panic!("expected an I/O error, got {other:?}"),
                },
                other => panic!("expected an error for {left:?} <> {right:?}, got {other:?}"),
            }
        }
        Ok(())
    }

    #[test]
    fn local_diff_returns_an_error_when_seeking_fails() -> Result<(), Box<dyn Error>> {
        assert_reread_fails(
            |_| Err(std::io::ErrorKind::PermissionDenied.into()),
            std::io::ErrorKind::PermissionDenied,
        )
    }

    #[test]
    fn local_diff_returns_an_error_when_a_record_is_gone_on_reread() -> Result<(), Box<dyn Error>> {
        assert_reread_fails(
            |data| {
                data.clear();
                Ok(())
            },
            std::io::ErrorKind::UnexpectedEof,
        )
    }

    // Rows are sent for comparison in batches of 256.
    #[test]
    fn local_diff_finds_first_and_last_row_around_batch_boundaries() -> Result<(), Box<dyn Error>> {
        for rows in [2u64, 255, 256, 257, 512, 600] {
            let csv = |changed: &str| {
                let mut csv = String::from("id,value\n");
                for id in 1..=rows {
                    let value = if id == 1 || id == rows { changed } else { "x" };
                    csv.push_str(&format!("{id},{value}\n"));
                }
                csv
            };
            let (left, right) = (csv("old"), csv("new"));

            #[cfg(feature = "rayon-threads")]
            let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new()?;
            #[cfg(not(feature = "rayon-threads"))]
            let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new();

            let mut diff_res = csv_diff.diff(
                Csv::with_reader_seek(left.as_bytes()),
                Csv::with_reader_seek(right.as_bytes()),
            )?;
            diff_res.sort_by_line();

            let modified = |id: u64| {
                let id_str = id.to_string();
                DiffByteRecord::Modify {
                    delete: ByteRecordLineInfo::new(
                        csv::ByteRecord::from(vec![id_str.as_str(), "old"]),
                        id + 1,
                    ),
                    add: ByteRecordLineInfo::new(
                        csv::ByteRecord::from(vec![id_str.as_str(), "new"]),
                        id + 1,
                    ),
                    field_indices: vec![1],
                }
            };
            assert_eq!(diff_res.as_slice(), &[modified(1), modified(rows)]);
        }
        Ok(())
    }

    fn streaming_diff(has_headers: bool, left: String, right: String) -> DiffByteRecordsIterator {
        #[cfg(feature = "rayon-threads")]
        let builder = qsv_diff::csv_diff::CsvByteDiffBuilder::new();
        #[cfg(not(feature = "rayon-threads"))]
        let builder = qsv_diff::csv_diff::CsvByteDiffBuilder::<CsvHashTaskSpawnerStdThreads>::new(
            CsvHashTaskSpawnerBuilderStdThreads::new(),
        );
        let csv = |data: String| -> Csv<Cursor<String>> {
            csv::ReaderBuilder::new()
                .has_headers(has_headers)
                .from_reader(Cursor::new(data))
                .into()
        };
        builder
            .build()
            .expect("valid builder")
            .diff(csv(left), csv(right))
    }

    #[test]
    fn streaming_diff_finds_first_and_last_row_around_batch_boundaries(
    ) -> Result<(), Box<dyn Error>> {
        for rows in [1u64, 2, 255, 256, 257, 512, 600] {
            let csv = |changed: &str| {
                let mut csv = String::from("id,value\n");
                for id in 1..=rows {
                    let value = if id == 1 || id == rows { changed } else { "x" };
                    csv.push_str(&format!("{id},{value}\n"));
                }
                csv
            };
            let mut diff_res =
                streaming_diff(true, csv("old"), csv("new")).try_to_diff_byte_records()?;
            diff_res.sort_by_line();

            let modified_lines: Vec<_> = diff_res
                .iter()
                .map(|diff| match diff {
                    DiffByteRecord::Modify { delete, add, .. } => (delete.line(), add.line()),
                    other => panic!("expected a modified row, got {other:?}"),
                })
                .collect();
            let mut expected = vec![(2, 2), (rows + 1, rows + 1)];
            expected.dedup();
            assert_eq!(modified_lines, expected, "{rows} rows");
        }
        Ok(())
    }

    #[test]
    fn streaming_diff_compares_all_rows_before_an_error() {
        const ROWS: u64 = 600;
        for bad_row in [1, 2, 256, 257, 300, 600] {
            let csv = |bad_row: Option<u64>| -> String {
                (1..=ROWS)
                    .map(|id| match bad_row {
                        Some(bad) if bad == id => format!("{id},x,surplus\n"),
                        _ => format!("{id},x\n"),
                    })
                    .collect()
            };
            let left = format!("id,value\n{}", csv(Some(bad_row)));
            let right = format!("id,value\n{}", csv(None));

            let mut errors = 0;
            let mut added_lines = Vec::new();
            for diff in streaming_diff(true, left, right) {
                match diff {
                    Ok(DiffByteRecord::Add(added)) => added_lines.push(added.line()),
                    Ok(other) => panic!("expected only added rows, got {other:?}"),
                    Err(_) => errors += 1,
                }
            }
            added_lines.sort_unstable();

            assert_eq!(errors, 1, "error in row {bad_row}");
            // the left CSV ends at the error, so only rows from there on have no counterpart
            let expected: Vec<_> = (bad_row + 1..=ROWS + 1).collect();
            assert_eq!(added_lines, expected, "error in row {bad_row}");
        }
    }

    // Each CSV fits into one batch. With more rows, the first two batches can be from the same CSV.
    #[test]
    fn streaming_diff_without_headers_uses_larger_column_count() {
        for rows in [1, 2, 200] {
            let two: String = (0..rows).map(|id| format!("{id},x\n")).collect();
            let three: String = (0..rows).map(|id| format!("{id},x,y\n")).collect();
            for (left, right, expected) in [
                (&two, &three, Some(3)),
                (&three, &two, Some(3)),
                (&two, &String::new(), Some(2)),
                (&String::new(), &three, Some(3)),
                (&String::new(), &String::new(), None),
            ] {
                let diff = streaming_diff(false, left.clone(), right.clone());
                assert_eq!(diff.num_columns(), expected, "{rows} rows");
            }
        }
    }

    // The rows exceed the capacity of the channel between parsers and comparison,
    // so no parser can finish before the comparison starts.
    #[cfg(feature = "rayon-threads")]
    #[test]
    fn streaming_diff_without_headers_finishes_with_one_thread() -> Result<(), Box<dyn Error>> {
        for rows in [0, 1, 2, 25_000] {
            let (sender, receiver) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let thread_pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(1)
                    .build()
                    .expect("can build thread pool");
                let csv_diff = qsv_diff::csv_diff::CsvByteDiffBuilder::new()
                    .rayon_thread_pool(std::sync::Arc::new(thread_pool))
                    .build()
                    .expect("valid builder");
                let csv = |value: &str| -> Csv<Cursor<String>> {
                    let data = (0..rows).map(|id| format!("{id},{value}\n")).collect();
                    csv::ReaderBuilder::new()
                        .has_headers(false)
                        .from_reader(Cursor::new(data))
                        .into()
                };
                let num_diffs = csv_diff.diff(csv("old"), csv("new")).count();
                let _ = sender.send(num_diffs);
            });
            let num_diffs = receiver
                .recv_timeout(std::time::Duration::from_secs(30))
                .map_err(|e| format!("diff of {rows} rows did not finish: {e}"))?;
            assert_eq!(num_diffs, rows);
        }
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn create_default_instance_and_diff_with_cursor() -> Result<(), Box<dyn Error>> {
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn local_create_default_instance_and_diff_without_cursor() -> Result<(), Box<dyn Error>> {
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_diff.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    // The `w` column exists only on the right, so it must be reported as modified.
    #[cfg(feature = "rayon-threads")]
    #[test]
    fn right_has_extra_column_is_modify_with_its_index() -> Result<(), Box<dyn Error>> {
        let csv_left = "\
                        id,v\n\
                        1,a";
        let csv_right = "\
                        id,v,w\n\
                        1,a,x";
        let expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["1", "a"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["1", "a", "x"]), 2),
            field_indices: vec![2],
        }];

        let diff_local = qsv_diff::csv_diff::CsvByteDiffLocal::new()?.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        )?;
        assert_eq!(diff_local.as_slice(), expected.as_slice());

        let diff_streaming = qsv_diff::csv_diff::CsvByteDiff::new()?
            .diff(
                Csv::with_reader(csv_left.as_bytes()),
                Csv::with_reader(csv_right.as_bytes()),
            )
            .try_to_diff_byte_records()?;
        assert_eq!(diff_streaming.as_slice(), expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    fn diff_with_keys(
        csv_left: &'static str,
        csv_right: &'static str,
        keys: &[usize],
        flexible: bool,
    ) -> Result<
        (
            qsv_diff::Result<qsv_diff::diff_result::DiffByteRecords>,
            qsv_diff::Result<qsv_diff::diff_result::DiffByteRecords>,
        ),
        Box<dyn Error>,
    > {
        let reader = |s: &'static str| {
            csv::ReaderBuilder::new()
                .flexible(flexible)
                .from_reader(Cursor::new(s.as_bytes()))
        };
        let local = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new()
            .primary_key_columns(keys.iter().copied())
            .build()?
            .diff(reader(csv_left).into(), reader(csv_right).into());
        let streaming = qsv_diff::csv_diff::CsvByteDiffBuilder::new()
            .primary_key_columns(keys.iter().copied())
            .build()?
            .diff(reader(csv_left).into(), reader(csv_right).into())
            .try_to_diff_byte_records();
        Ok((local, streaming))
    }

    #[cfg(feature = "rayon-threads")]
    fn assert_key_out_of_range(
        res: qsv_diff::Result<qsv_diff::diff_result::DiffByteRecords>,
        expected_side: Option<Side>,
        expected_line: u64,
        expected_column: usize,
        expected_len: usize,
    ) {
        match res {
            Err(CsvDiffError::KeyColumnOutOfRange {
                side,
                line,
                column,
                len,
            }) => {
                if let Some(expected_side) = expected_side {
                    assert_eq!(side, expected_side);
                }
                assert_eq!(
                    (line, column, len),
                    (expected_line, expected_column, expected_len)
                );
            }
            other => panic!("expected KeyColumnOutOfRange, got {other:?}"),
        }
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn key_column_out_of_range_on_both_sides_is_an_error() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n2,b";
        let csv_right = "id,v\n1,a\n2,c";
        let (local, streaming) = diff_with_keys(csv_left, csv_right, &[5], false)?;
        assert_key_out_of_range(local, None, 2, 5, 2);
        assert_key_out_of_range(streaming, None, 2, 5, 2);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn key_columns_partly_out_of_range_is_an_error() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n2,b";
        let csv_right = "id,v\n1,a\n2,c";
        let (local, streaming) = diff_with_keys(csv_left, csv_right, &[0, 5], false)?;
        assert_key_out_of_range(local, None, 2, 5, 2);
        assert_key_out_of_range(streaming, None, 2, 5, 2);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn key_column_out_of_range_on_right_only_is_an_error() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v,k\n1,a,x\n2,b,y";
        let csv_right = "id,v\n1,a\n2,c";
        let (local, streaming) = diff_with_keys(csv_left, csv_right, &[2], false)?;
        assert_key_out_of_range(local, Some(Side::Right), 2, 2, 2);
        assert_key_out_of_range(streaming, Some(Side::Right), 2, 2, 2);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn key_column_missing_in_short_row_mid_file_is_an_error() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n2\n3,c";
        let csv_right = "id,v\n1,a\n2,b\n3,c";
        let (local, streaming) = diff_with_keys(csv_left, csv_right, &[1], true)?;
        assert_key_out_of_range(local, Some(Side::Left), 3, 1, 1);
        assert_key_out_of_range(streaming, Some(Side::Left), 3, 1, 1);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn key_column_out_of_range_with_headers_only_is_not_an_error() -> Result<(), Box<dyn Error>> {
        let (local, streaming) = diff_with_keys("id,v", "id,v", &[5], false)?;
        assert!(local?.as_slice().is_empty());
        assert!(streaming?.as_slice().is_empty());
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    fn diff_with_duplicate_key_checks(
        csv_left: &'static str,
        csv_right: &'static str,
        keys: &[usize],
        left: DuplicateKeyCheck,
        right: DuplicateKeyCheck,
    ) -> Result<
        (
            qsv_diff::Result<qsv_diff::diff_result::DiffByteRecords>,
            qsv_diff::Result<qsv_diff::diff_result::DiffByteRecords>,
        ),
        Box<dyn Error>,
    > {
        let local = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new()
            .primary_key_columns(keys.iter().copied())
            .duplicate_key_check(Side::Left, left)
            .duplicate_key_check(Side::Right, right)
            .build()?
            .diff(
                Csv::with_reader_seek(csv_left.as_bytes()),
                Csv::with_reader_seek(csv_right.as_bytes()),
            )
            .map(|mut d| {
                d.sort_by_line();
                d
            });
        let streaming = qsv_diff::csv_diff::CsvByteDiffBuilder::new()
            .primary_key_columns(keys.iter().copied())
            .duplicate_key_check(Side::Left, left)
            .duplicate_key_check(Side::Right, right)
            .build()?
            .diff(
                Csv::with_reader(csv_left.as_bytes()),
                Csv::with_reader(csv_right.as_bytes()),
            )
            .try_to_diff_byte_records()
            .map(|mut d| {
                d.sort_by_line();
                d
            });
        Ok((local, streaming))
    }

    #[cfg(feature = "rayon-threads")]
    fn assert_duplicate_key(
        res: qsv_diff::Result<qsv_diff::diff_result::DiffByteRecords>,
        expected_side: Side,
        expected_line: u64,
    ) {
        match res {
            Err(CsvDiffError::DuplicateKey { side, line }) => {
                assert_eq!((side, line), (expected_side, expected_line));
            }
            other => panic!("expected DuplicateKey, got {other:?}"),
        }
    }

    #[cfg(feature = "rayon-threads")]
    const ON: DuplicateKeyCheck = DuplicateKeyCheck::On {
        capacity_hint: None,
    };

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn duplicate_key_reports_first_repeat_line() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n2,b\n1,c\n2,d";
        let csv_right = "id,v\n1,a\n2,b";
        for _ in 0..20 {
            let (local, streaming) =
                diff_with_duplicate_key_checks(csv_left, csv_right, &[0], ON, ON)?;
            assert_duplicate_key(local, Side::Left, 4);
            assert_duplicate_key(streaming, Side::Left, 4);
        }
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn duplicate_key_on_right_with_capacity_hint() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n2,b";
        let csv_right = "id,v\n1,a\n2,b\n2,c";
        let right = DuplicateKeyCheck::On {
            capacity_hint: Some(3),
        };
        let (local, streaming) = diff_with_duplicate_key_checks(
            csv_left,
            csv_right,
            &[0],
            DuplicateKeyCheck::Off,
            right,
        )?;
        assert_duplicate_key(local, Side::Right, 4);
        assert_duplicate_key(streaming, Side::Right, 4);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn duplicate_key_check_is_per_side_and_off_by_default() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n2,b";
        let csv_right = "id,v\n1,a\n2,b\n2,c";
        let off = DuplicateKeyCheck::Off;
        for (left, right) in [(off, off), (ON, off)] {
            let (local, streaming) =
                diff_with_duplicate_key_checks(csv_left, csv_right, &[0], left, right)?;
            assert!(local.is_ok(), "{local:?}");
            assert!(streaming.is_ok(), "{streaming:?}");
        }
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn duplicate_key_check_uses_the_whole_compound_key() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,k,v\n1,a,x\n1,b,y";
        let csv_right = "id,k,v\n1,a,x\n1,b,z";
        let (local, streaming) =
            diff_with_duplicate_key_checks(csv_left, csv_right, &[0, 1], ON, ON)?;
        let expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["1", "b", "y"]), 3),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["1", "b", "z"]), 3),
            field_indices: vec![2],
        }];
        assert_eq!(local?.as_slice(), expected.as_slice());
        assert_eq!(streaming?.as_slice(), expected.as_slice());
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn duplicate_key_check_ignores_an_unallocatable_capacity_hint() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n1,a\n1,b";
        let csv_right = "id,v\n1,a";
        let huge = DuplicateKeyCheck::On {
            capacity_hint: Some(usize::MAX),
        };
        let (local, streaming) =
            diff_with_duplicate_key_checks(csv_left, csv_right, &[0], huge, huge)?;
        assert_duplicate_key(local, Side::Left, 3);
        assert_duplicate_key(streaming, Side::Left, 3);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn duplicate_empty_keys_are_duplicates() -> Result<(), Box<dyn Error>> {
        let csv_left = "id,v\n,a\n,b";
        let csv_right = "id,v\n,a";
        let (local, streaming) = diff_with_duplicate_key_checks(csv_left, csv_right, &[0], ON, ON)?;
        assert_duplicate_key(local, Side::Left, 3);
        assert_duplicate_key(streaming, Side::Left, 3);
        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn streaming_create_default_instance_and_diff_without_cursor() -> Result<(), Box<dyn Error>> {
        let csv_diff = qsv_diff::csv_diff::CsvByteDiff::new()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let diff_res = csv_diff.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let diff_rows_actual: Vec<DiffByteRecord> =
            diff_res.collect::<qsv_diff::Result<Vec<_>>>()?;

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected);

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn local_create_instance_with_builder_and_diff_with_cursor() -> Result<(), Box<dyn Error>> {
        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&thread_pool)
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn local_create_instance_with_builder_and_diff_without_cursor() -> Result<(), Box<dyn Error>> {
        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&thread_pool)
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_diff.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn streaming_create_instance_with_builder_and_diff_without_cursor() -> Result<(), Box<dyn Error>>
    {
        use std::sync::Arc;

        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffBuilder::new()
            .rayon_thread_pool(Arc::new(thread_pool))
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let diff_res = csv_diff.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let diff_rows_actual = diff_res.collect::<qsv_diff::Result<Vec<DiffByteRecord>>>()?;

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected);

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn local_create_instance_with_builder_set_all_and_diff() -> Result<(), Box<dyn Error>> {
        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&thread_pool)
            .primary_key_columns(std::iter::once(0))
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn streaming_create_instance_with_builder_set_all_and_diff() -> Result<(), Box<dyn Error>> {
        use std::sync::Arc;

        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffBuilder::new()
            .rayon_thread_pool(Arc::new(thread_pool))
            .primary_key_columns(std::iter::once(0))
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let diff_res = csv_diff.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let diff_rows_actual = diff_res.collect::<qsv_diff::Result<Vec<DiffByteRecord>>>()?;

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected);

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn local_diffbyterecords_sort_by_columns() -> Result<(), Box<dyn Error>> {
        use qsv_diff::diff_result::ColumnIdx;

        let thread_pool = rayon::ThreadPoolBuilder::new().build()?;
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new()
            .rayon_thread_pool(&thread_pool)
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,_,c\n\
                        c,_,_";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,_,d\n\
                        b,_,_";
        let mut diff_res = csv_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        )?;

        diff_res.sort_by_columns(vec![ColumnIdx::IdxForBoth(0)])?;

        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![
            DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "_", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "_", "d"]), 2),
                field_indices: vec![2],
            },
            DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["b", "_", "_"]),
                3,
            )),
            DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["c", "_", "_"]),
                3,
            )),
        ];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn local_diff_result_should_have_max_columns_and_headers() -> Result<(), Box<dyn Error>> {
        let csv_diff = qsv_diff::csv_diff::CsvByteDiffLocal::new()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,_,c\n\
                        c,_,_";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,_,d\n\
                        b,_,_";
        let diff_res = csv_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        )?;

        let num_cols_actual = diff_res.num_columns();
        let num_cols_expected = Some(3);

        assert_eq!(num_cols_actual, num_cols_expected);

        let headers_actual = (
            diff_res.headers().headers_left(),
            diff_res.headers().headers_right(),
        );
        let r: csv::ByteRecord = vec!["header1", "header2", "header3"].into();
        let headers_expected = (Some(&r), Some(&r));

        assert_eq!(headers_actual, headers_expected.clone());

        let iter = diff_res.into_iter();

        let num_cols_actual = iter.num_columns();
        let num_cols_expected = Some(3);

        assert_eq!(num_cols_actual, num_cols_expected);

        let headers_actual = (
            iter.headers().headers_left(),
            iter.headers().headers_right(),
        );

        assert_eq!(headers_actual, headers_expected);

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn streaming_diff_result_should_have_max_columns_and_headers() -> Result<(), Box<dyn Error>> {
        let csv_diff = qsv_diff::csv_diff::CsvByteDiff::new()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,_,c\n\
                        c,_,_";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,_,d\n\
                        b,_,_";
        let diff_res = csv_diff.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let num_cols_actual = diff_res.num_columns();
        let num_cols_expected = Some(3);

        assert_eq!(num_cols_actual, num_cols_expected);

        let r: csv::ByteRecord = vec!["header1", "header2", "header3"].into();
        let (headers_left_actual, headers_right_actual) = (
            diff_res.headers().headers_left(),
            diff_res.headers().headers_right(),
        );
        let (headers_left_expected, headers_right_expected) = (r.clone(), r.clone());

        assert_eq!(
            headers_left_actual
                .ok_or("No left headers".to_string())?
                .map_err(|e| e.to_string())?,
            &headers_left_expected
        );
        assert_eq!(
            headers_right_actual
                .ok_or("No right headers".to_string())?
                .map_err(|e| e.to_string())?,
            &headers_right_expected
        );

        let iter = diff_res.into_iter();

        let num_cols_actual = iter.num_columns();
        let num_cols_expected = Some(3);

        assert_eq!(num_cols_actual, num_cols_expected);

        let (headers_left_actual, headers_right_actual) = (
            iter.headers().headers_left(),
            iter.headers().headers_right(),
        );

        let (headers_left_expected, headers_right_expected) = (r.clone(), r.clone());

        assert_eq!(
            headers_left_actual
                .ok_or("No left headers".to_string())?
                .map_err(|e| e.to_string())?,
            &headers_left_expected
        );
        assert_eq!(
            headers_right_actual
                .ok_or("No right headers".to_string())?
                .map_err(|e| e.to_string())?,
            &headers_right_expected
        );

        let into_iter = iter.try_to_diff_byte_records()?.into_iter();

        let num_cols_actual = into_iter.num_columns();
        let num_cols_expected = Some(3);

        assert_eq!(num_cols_actual, num_cols_expected);

        let (headers_left_actual, headers_right_actual) = (
            into_iter.headers().headers_left(),
            into_iter.headers().headers_right(),
        );

        let (headers_left_expected, headers_right_expected) = (Some(&r), Some(&r));

        assert_eq!(headers_left_actual, headers_left_expected);
        assert_eq!(headers_right_actual, headers_right_expected);

        Ok(())
    }

    #[cfg(feature = "rayon-threads")]
    #[test]
    fn streaming_collect_into_diffbyterecords_then_sort_by_columns() -> Result<(), Box<dyn Error>> {
        use qsv_diff::diff_result::{ColumnIdx, DiffByteRecords};

        let csv_diff = qsv_diff::csv_diff::CsvByteDiffBuilder::new().build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,_,c\n\
                        c,_,_";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,_,d\n\
                        b,_,_";
        let diff_res = csv_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        );

        let mut diff_res: DiffByteRecords = diff_res.try_to_diff_byte_records()?;

        diff_res.sort_by_columns(vec![ColumnIdx::IdxForBoth(0)])?;
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![
            DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "_", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "_", "d"]), 2),
                field_indices: vec![2],
            },
            DiffByteRecord::Add(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["b", "_", "_"]),
                3,
            )),
            DiffByteRecord::Delete(ByteRecordLineInfo::new(
                csv::ByteRecord::from(vec!["c", "_", "_"]),
                3,
            )),
        ];

        assert_eq!(diff_rows_actual, diff_rows_expected.as_slice());

        Ok(())
    }

    #[cfg(feature = "crossbeam-threads")]
    #[test]
    fn local_create_instance_with_builder_crossbeam_and_diff_with_cursor(
    ) -> Result<(), Box<dyn Error>> {
        use qsv_diff::csv_hash_task_spawner::CsvHashTaskSpawnerLocalBuilderCrossbeam;

        let csv_byte_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new(
            CsvHashTaskSpawnerLocalBuilderCrossbeam::new(),
        )
        .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_byte_diff.diff(
            Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
            Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected);

        Ok(())
    }

    #[cfg(feature = "crossbeam-threads")]
    #[test]
    fn local_create_instance_with_builder_crossbeam_and_diff_without_cursor(
    ) -> Result<(), Box<dyn Error>> {
        use qsv_diff::csv_hash_task_spawner::CsvHashTaskSpawnerLocalBuilderCrossbeam;

        let csv_byte_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new(
            CsvHashTaskSpawnerLocalBuilderCrossbeam::new(),
        )
        .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let mut diff_res = csv_byte_diff.diff(
            Csv::with_reader_seek(csv_left.as_bytes()),
            Csv::with_reader_seek(csv_right.as_bytes()),
        )?;

        diff_res.sort_by_line();
        let diff_rows_actual = diff_res.as_slice();

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected);

        Ok(())
    }

    #[cfg(not(feature = "rayon-threads"))]
    #[test]
    fn streaming_create_instance_with_builder_std_threads_and_diff_without_cursor(
    ) -> Result<(), Box<dyn Error>> {
        let csv_byte_diff =
            qsv_diff::csv_diff::CsvByteDiffBuilder::<CsvHashTaskSpawnerStdThreads>::new(
                CsvHashTaskSpawnerBuilderStdThreads::new(),
            )
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let diff_res = csv_byte_diff.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let diff_rows_actual = diff_res.collect::<qsv_diff::Result<Vec<DiffByteRecord>>>()?;

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(diff_rows_actual, diff_rows_expected);

        Ok(())
    }

    #[cfg(not(feature = "rayon-threads"))]
    #[test]
    fn streaming_create_instance_with_builder_std_threads_and_diff_and_try_into(
    ) -> Result<(), Box<dyn Error>> {
        let csv_byte_diff =
            qsv_diff::csv_diff::CsvByteDiffBuilder::<CsvHashTaskSpawnerStdThreads>::new(
                CsvHashTaskSpawnerBuilderStdThreads::new(),
            )
            .build()?;
        let csv_left = "\
                        header1,header2,header3\n\
                        a,b,c";
        let csv_right = "\
                        header1,header2,header3\n\
                        a,b,d";
        let diff_res = csv_byte_diff.diff(
            Csv::with_reader(csv_left.as_bytes()),
            Csv::with_reader(csv_right.as_bytes()),
        );

        let diff_byte_records_actual: DiffByteRecords = diff_res.try_to_diff_byte_records()?;

        let diff_rows_expected = vec![DiffByteRecord::Modify {
            delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
            add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
            field_indices: vec![2],
        }];

        assert_eq!(
            diff_byte_records_actual.as_slice(),
            diff_rows_expected.as_slice()
        );

        Ok(())
    }

    #[cfg(not(feature = "rayon-threads"))]
    mod custom_scoped_threads {
        use super::*;
        use pretty_assertions::assert_eq;
        use qsv_diff::{
            csv_hash_task_spawner::{
                CsvHashTaskLineSenders, CsvHashTaskSpawnerLocal, CsvHashTaskSpawnerLocalBuilder,
            },
            csv_parse_result::{CsvParseResultLeft, CsvParseResultRight, RecordHashWithPosition},
        };
        use std::{
            collections::HashSet,
            io::{Read, Seek},
        };

        struct CsvHashTaskSpawnerCustomLocal {
            pool: scoped_pool::Pool,
        }

        impl CsvHashTaskSpawnerCustomLocal {
            pub fn new(pool_size: usize) -> Self {
                Self {
                    pool: scoped_pool::Pool::new(pool_size),
                }
            }
        }

        impl CsvHashTaskSpawnerLocal for CsvHashTaskSpawnerCustomLocal {
            fn spawn_hashing_tasks_and_send_result<R>(
                &self,
                csv_hash_task_senders_left: CsvHashTaskLineSenders<R>,
                csv_hash_task_senders_right: CsvHashTaskLineSenders<R>,
                primary_key_columns: &HashSet<usize>,
            ) where
                R: Read + Seek + Send,
            {
                self.pool.scoped(move |s| {
                    s.recurse(move |s| {
                        s.execute(move || {
                            Self::parse_hash_and_send_for_compare::<
                                R,
                                CsvParseResultLeft<RecordHashWithPosition>,
                            >(
                                csv_hash_task_senders_left, primary_key_columns
                            );
                        });
                        s.execute(move || {
                            Self::parse_hash_and_send_for_compare::<
                                R,
                                CsvParseResultRight<RecordHashWithPosition>,
                            >(
                                csv_hash_task_senders_right, primary_key_columns
                            );
                        });
                    });
                });
            }
        }

        struct CsvHashTaskSpawnerBuilderCustom {
            pool_size: usize,
        }

        impl CsvHashTaskSpawnerBuilderCustom {
            pub fn new(pool_size: usize) -> Self {
                Self { pool_size }
            }
        }

        impl CsvHashTaskSpawnerLocalBuilder<CsvHashTaskSpawnerCustomLocal>
            for CsvHashTaskSpawnerBuilderCustom
        {
            fn build(self) -> CsvHashTaskSpawnerCustomLocal {
                CsvHashTaskSpawnerCustomLocal::new(self.pool_size)
            }
        }
        #[test]
        fn local_create_instance_with_builder_custom_scoped_threads_and_diff(
        ) -> Result<(), Box<dyn Error>> {
            let csv_byte_diff = qsv_diff::csv_diff::CsvByteDiffLocalBuilder::new(
                CsvHashTaskSpawnerBuilderCustom::new(4),
            )
            .primary_key_columns(std::iter::once(0))
            .build()?;
            let csv_left = "\
                            header1,header2,header3\n\
                            a,b,c";
            let csv_right = "\
                            header1,header2,header3\n\
                            a,b,d";
            let mut diff_res = csv_byte_diff.diff(
                Csv::with_reader_seek(Cursor::new(csv_left.as_bytes())),
                Csv::with_reader_seek(Cursor::new(csv_right.as_bytes())),
            )?;

            diff_res.sort_by_line();
            let diff_rows_actual = diff_res.as_slice();

            let diff_rows_expected = vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
                field_indices: vec![2],
            }];

            assert_eq!(diff_rows_actual, diff_rows_expected);

            Ok(())
        }
    }

    #[cfg(not(feature = "rayon-threads"))]
    mod custom_threads {
        use super::*;
        use crossbeam_channel::bounded;
        use pretty_assertions::assert_eq;
        use qsv_diff::{
            csv_hash_task_spawner::{CsvHashTaskSpawner, CsvHashTaskSpawnerBuilder},
            csv_parse_result::{CsvByteRecordWithHash, CsvParseResultLeft, CsvParseResultRight},
        };
        use std::{collections::HashSet, io::Read};

        struct CsvHashTaskSpawnerCustom;

        impl CsvHashTaskSpawnerCustom {
            pub fn new() -> Self {
                Self
            }
        }

        impl CsvHashTaskSpawner for CsvHashTaskSpawnerCustom {
            fn spawn_hashing_tasks_and_send_result<R: Read + Send + 'static>(
                self,
                csv_hash_task_sender_left: qsv_diff::csv_hash_task_spawner::CsvHashTaskSenderWithRecycleReceiver<R>,
                csv_hash_task_sender_right: qsv_diff::csv_hash_task_spawner::CsvHashTaskSenderWithRecycleReceiver<R>,
                csv_hash_receiver_comparer: qsv_diff::csv_hash_receiver_comparer::CsvHashReceiverStreamComparer,
                primary_key_columns: HashSet<usize>,
            ) -> (
                Self,
                crossbeam_channel::Receiver<qsv_diff::diff_result::DiffByteRecordsIterator>,
            )
            where
                Self: Sized,
            {
                let (sender, receiver) = bounded(1);

                let prim_key_columns_clone = primary_key_columns.clone();

                std::thread::spawn(move || {
                    sender
                        .send(csv_hash_receiver_comparer.recv_hashes_and_compare())
                        .unwrap();
                });

                std::thread::spawn(move || {
                    Self::parse_hash_and_send_for_compare::<
                        R,
                        CsvParseResultLeft<CsvByteRecordWithHash>,
                    >(csv_hash_task_sender_left, primary_key_columns);
                });

                std::thread::spawn(move || {
                    Self::parse_hash_and_send_for_compare::<
                        R,
                        CsvParseResultRight<CsvByteRecordWithHash>,
                    >(csv_hash_task_sender_right, prim_key_columns_clone);
                });

                (self, receiver)
            }
        }

        struct CsvHashTaskSpawnerBuilderCustom;

        impl CsvHashTaskSpawnerBuilderCustom {
            pub fn new() -> Self {
                Self
            }
        }

        impl CsvHashTaskSpawnerBuilder<CsvHashTaskSpawnerCustom> for CsvHashTaskSpawnerBuilderCustom {
            fn build(self) -> CsvHashTaskSpawnerCustom {
                CsvHashTaskSpawnerCustom::new()
            }
        }
        #[test]
        fn streaming_create_instance_with_builder_custom_threads_and_diff(
        ) -> Result<(), Box<dyn Error>> {
            let csv_byte_diff =
                qsv_diff::csv_diff::CsvByteDiffBuilder::new(CsvHashTaskSpawnerBuilderCustom::new())
                    .primary_key_columns(std::iter::once(0))
                    .build()?;
            let csv_left = "\
                            header1,header2,header3\n\
                            a,b,c";
            let csv_right = "\
                            header1,header2,header3\n\
                            a,b,d";
            let diff_res = csv_byte_diff.diff(
                Csv::with_reader(csv_left.as_bytes()),
                Csv::with_reader(csv_right.as_bytes()),
            );

            let diff_rows_actual = diff_res.collect::<qsv_diff::Result<Vec<DiffByteRecord>>>()?;

            let diff_rows_expected = vec![DiffByteRecord::Modify {
                delete: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "c"]), 2),
                add: ByteRecordLineInfo::new(csv::ByteRecord::from(vec!["a", "b", "d"]), 2),
                field_indices: vec![2],
            }];

            assert_eq!(diff_rows_actual, diff_rows_expected);

            Ok(())
        }
    }
}
