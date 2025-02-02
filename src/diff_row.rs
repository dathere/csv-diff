use std::cmp::Ordering;

#[derive(Debug, PartialEq, Clone)]
pub enum DiffByteRecord {
    Add(ByteRecordLineInfo),
    Modify {
        delete: ByteRecordLineInfo,
        add: ByteRecordLineInfo,
        field_indices: Vec<usize>,
    },
    Delete(ByteRecordLineInfo),
}

impl DiffByteRecord {
    pub fn line_num(&self) -> LineNum {
        match self {
            Self::Add(rli) | Self::Delete(rli) => LineNum::OneSide(rli.line),
            Self::Modify {
                delete: deleted,
                add: added,
                ..
            } => LineNum::BothSides {
                for_deleted: deleted.line,
                for_added: added.line,
            },
        }
    }

    pub(crate) fn cmp_by_line(&self, other: &DiffByteRecord) -> Ordering {
        match (self.line_num(), other.line_num()) {
            (LineNum::OneSide(line_num_a), LineNum::OneSide(line_num_b)) => line_num_a
                .cmp(&line_num_b)
                .then(if matches!(self, DiffByteRecord::Delete(..)) {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }),
            (
                LineNum::OneSide(line_num_a),
                LineNum::BothSides {
                    for_deleted: modify_line_del,
                    for_added: modify_line_add,
                },
            ) => line_num_a
                .cmp(if modify_line_del < modify_line_add {
                    &modify_line_del
                } else {
                    &modify_line_add
                })
                .then(if matches!(self, DiffByteRecord::Delete(..)) {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }),
            (
                LineNum::BothSides {
                    for_deleted: modify_line_del,
                    for_added: modify_line_add,
                },
                LineNum::OneSide(line_num_b),
            ) => if modify_line_del < modify_line_add {
                &modify_line_del
            } else {
                &modify_line_add
            }
            .cmp(&line_num_b)
            .then(if matches!(other, DiffByteRecord::Add(..)) {
                Ordering::Less
            } else {
                Ordering::Greater
            }),
            (
                LineNum::BothSides {
                    for_deleted: modify_line_del_a,
                    for_added: modify_line_add_a,
                },
                LineNum::BothSides {
                    for_deleted: modify_line_del_b,
                    for_added: modify_line_add_b,
                },
            ) => if modify_line_del_a < modify_line_add_a {
                &modify_line_del_a
            } else {
                &modify_line_add_a
            }
            .cmp(if modify_line_del_b < modify_line_add_b {
                &modify_line_del_b
            } else {
                &modify_line_add_b
            })
            // this will _never_ compare to `Ordering::Equal`, because
            // one and the same line on one side of the comparison
            // can't be in two different `DiffByteRecord`s
            .then(modify_line_del_a.cmp(&modify_line_del_b)),
        }
    }
}

pub enum LineNum {
    OneSide(u64),
    BothSides { for_deleted: u64, for_added: u64 },
}

#[derive(Debug, PartialEq, Clone)]
pub struct ByteRecordLineInfo {
    byte_record: csv::ByteRecord,
    line: u64,
}

impl ByteRecordLineInfo {
    pub fn new(byte_record: csv::ByteRecord, line: u64) -> Self {
        Self { byte_record, line }
    }

    pub fn byte_record(&self) -> &csv::ByteRecord {
        &self.byte_record
    }

    pub fn into_byte_record(self) -> csv::ByteRecord {
        self.byte_record
    }

    pub fn line(&self) -> u64 {
        self.line
    }
}
