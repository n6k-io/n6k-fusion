use super::InMySql;

pub(super) struct Boolean;

/// MySQL's `BOOLEAN` is a `TINYINT`, read as one.
impl InMySql for Boolean {
    fn held(&self) -> bool {
        true
    }

    fn literal_as_is(&self) -> bool {
        true
    }
}
