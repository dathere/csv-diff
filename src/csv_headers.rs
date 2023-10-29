use std::cmp::max;

use csv::ByteRecord;

#[derive(Debug, Default)]
pub struct HeadersParsed {
    pub(crate) headers_left: Option<csv::Result<ByteRecord>>,
    pub(crate) headers_right: Option<csv::Result<ByteRecord>>,
}

impl HeadersParsed {
    pub(crate) fn new(
        headers_left: Option<csv::Result<ByteRecord>>,
        headers_right: Option<csv::Result<ByteRecord>>,
    ) -> Self {
        Self {
            headers_left,
            headers_right,
        }
    }

    pub fn headers_left(&self) -> Option<Result<&ByteRecord, &csv::Error>> {
        Some(self.headers_left.as_ref()?.as_ref())
    }

    pub fn headers_right(&self) -> Option<Result<&ByteRecord, &csv::Error>> {
        Some(self.headers_right.as_ref()?.as_ref())
    }

    pub(crate) fn max_num_cols(&self) -> Option<usize> {
        max(
            self.headers_left()
                .and_then(|hl| hl.as_ref().map(|csv| csv.len()).ok()),
            self.headers_right()
                .and_then(|hr| hr.as_ref().map(|csv| csv.len()).ok()),
        )
    }
}

impl
    From<(
        Option<csv::Result<ByteRecord>>,
        Option<csv::Result<ByteRecord>>,
    )> for HeadersParsed
{
    fn from(
        (headers_left, headers_right): (
            Option<csv::Result<ByteRecord>>,
            Option<csv::Result<ByteRecord>>,
        ),
    ) -> Self {
        Self::new(headers_left, headers_right)
    }
}

#[derive(Debug, Default, PartialEq, Clone)]
pub struct Headers {
    pub(crate) headers_left: Option<ByteRecord>,
    pub(crate) headers_right: Option<ByteRecord>,
}
impl Headers {
    pub(crate) fn new(headers_left: Option<ByteRecord>, headers_right: Option<ByteRecord>) -> Self {
        Self {
            headers_left,
            headers_right,
        }
    }

    pub fn headers_left(&self) -> Option<&ByteRecord> {
        self.headers_left.as_ref()
    }

    pub fn headers_right(&self) -> Option<&ByteRecord> {
        self.headers_right.as_ref()
    }

    pub(crate) fn max_num_cols(&self) -> Option<usize> {
        max(
            self.headers_left().map(|hl| hl.len()),
            self.headers_right().map(|hr| hr.len()),
        )
    }
}

impl From<(Option<ByteRecord>, Option<ByteRecord>)> for Headers {
    fn from((headers_left, headers_right): (Option<ByteRecord>, Option<ByteRecord>)) -> Self {
        Self::new(headers_left, headers_right)
    }
}

impl TryFrom<HeadersParsed> for Headers {
    type Error = csv::Error;

    fn try_from(value: HeadersParsed) -> Result<Self, Self::Error> {
        Ok((
            value.headers_left.transpose()?,
            value.headers_right.transpose()?,
        )
            .into())
    }
}
