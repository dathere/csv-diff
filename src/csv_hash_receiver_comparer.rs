use crate::{
    csv_diff::DuplicateKeyChecks,
    csv_headers::HeadersParsed,
    csv_parse_result::{CsvByteRecordWithHash, CsvLeftRightParseResult},
    diff_result::{DiffByteRecordFirstRow, DiffByteRecordsIterator},
};
use crossbeam_channel::{Receiver, Sender};

pub struct CsvHashReceiverStreamComparer {
    receiver: Receiver<CsvLeftRightParseResult<CsvByteRecordWithHash>>,
    sender_csv_records_recycle: Sender<csv::ByteRecord>,
    headers: HeadersParsed,
    duplicate_key_checks: DuplicateKeyChecks,
}

impl CsvHashReceiverStreamComparer {
    pub(crate) fn new(
        receiver: Receiver<CsvLeftRightParseResult<CsvByteRecordWithHash>>,
        sender_csv_records_recycle: Sender<csv::ByteRecord>,
    ) -> Self {
        Self {
            receiver,
            sender_csv_records_recycle,
            headers: Default::default(),
            duplicate_key_checks: Default::default(),
        }
    }
    pub fn recv_hashes_and_compare(self) -> DiffByteRecordsIterator {
        DiffByteRecordFirstRow::new(self.receiver, self.sender_csv_records_recycle, self.headers)
            .into_diff_byte_record_iter()
            .with_duplicate_key_checks(self.duplicate_key_checks)
    }
    pub(crate) fn headers(mut self, headers: HeadersParsed) -> Self {
        self.headers = headers;
        self
    }
    pub(crate) fn duplicate_key_checks(mut self, checks: DuplicateKeyChecks) -> Self {
        self.duplicate_key_checks = checks;
        self
    }
}
