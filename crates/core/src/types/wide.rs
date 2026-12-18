//! Whole numbers wider than Arrow's integers, each held as a whole `Decimal256`, which Arrow compares, sorts and adds as
//! numbers. DuckDB holds them in layouts of its own (`duckdb`).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Decimal256Array, FixedSizeBinaryArray};
use datafusion::arrow::datatypes::{DataType, Decimal256Type, Field, i256};

use super::definition::{exact, strict};
use super::duckdb::{opaque, opaque_field};
use super::{Type, TypeError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wide {
    I128,
    U128,
    /// DuckDB's `BIGNUM`, of any size there: of more than 76 digits here, it does not fit.
    Big,
}

impl Wide {
    pub(super) fn digits(self) -> u8 {
        match self {
            Self::I128 | Self::U128 => 39,
            Self::Big => 76,
        }
    }

    pub(super) fn held(self) -> DataType {
        DataType::Decimal256(self.digits(), 0)
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::I128 => "n6k.hugeint",
            Self::U128 => "n6k.uhugeint",
            Self::Big => "n6k.bignum",
        }
    }

    /// DuckDB's name of it in its label, and how it holds it.
    fn in_duckdb(self) -> (&'static str, DataType) {
        match self {
            Self::I128 => ("hugeint", DataType::FixedSizeBinary(16)),
            Self::U128 => ("uhugeint", DataType::FixedSizeBinary(16)),
            Self::Big => ("bignum", DataType::Binary),
        }
    }

    fn least(self) -> i256 {
        match self {
            Self::I128 => i256::from_i128(i128::MIN),
            Self::U128 => i256::ZERO,
            Self::Big => self.most().wrapping_neg(),
        }
    }

    fn most(self) -> i256 {
        match self {
            Self::I128 => i256::from_i128(i128::MAX),
            Self::U128 => i256::from_parts(u128::MAX, 0),
            Self::Big => i256::from_i128(10).wrapping_pow(76).wrapping_sub(i256::ONE),
        }
    }

    pub(super) fn is(self, name: &str, metadata: Option<&str>, held: &DataType) -> bool {
        let (called, duckdb_held) = self.in_duckdb();
        (name == self.label() && *held == self.held())
            || (opaque(name, metadata).as_deref() == Some(called) && *held == duckdb_held)
    }

    /// Of DuckDB's layout, if they are in it.
    pub(super) fn plain(self, values: &ArrayRef) -> Option<ArrayRef> {
        let numbers: Option<Decimal256Array> = match values.data_type() {
            DataType::FixedSizeBinary(16) => {
                let bytes = values.as_fixed_size_binary();
                let number = |bytes: &[u8]| {
                    let bytes: [u8; 16] = bytes.try_into().ok()?;
                    Some(match self {
                        Self::U128 => i256::from_parts(u128::from_le_bytes(bytes), 0),
                        Self::I128 | Self::Big => i256::from_i128(i128::from_le_bytes(bytes)),
                    })
                };
                bytes.iter().map(|value| value.map_or(Some(None), |value| number(value).map(Some))).collect()
            }
            DataType::Binary => {
                let numbers =
                    values.as_binary::<i32>().iter().map(|value| value.map_or(Some(None), |v| of_bignum(v).map(Some)));
                numbers.collect()
            }
            _ => return Some(Arc::clone(values)),
        };
        Some(Arc::new(numbers?.with_precision_and_scale(self.digits(), 0).ok()?))
    }

    pub(super) fn fitted(self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let made = match from {
            Type::Text => {
                let texts = strict(values, &DataType::Utf8)?;
                texts.as_string::<i32>().iter().flatten().all(is_whole).then_some(())?;
                strict(&texts, &self.held())?
            }
            _ => exact(values, &self.held(), values.data_type())?,
        };
        let (least, most) = (self.least(), self.most());
        made.as_primitive::<Decimal256Type>().iter().flatten().all(|n| least <= n && n <= most).then_some(made)
    }

    pub(super) fn duckdb_field(self, name: &str, nullable: bool) -> Field {
        let (called, held) = self.in_duckdb();
        opaque_field(name, nullable, held, called)
    }

    pub(super) fn to_duckdb(self, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        let numbers = values.as_primitive_opt::<Decimal256Type>().ok_or(TypeError::DoesNotFit(self.of()))?;
        let made: ArrayRef = match self {
            Self::I128 | Self::U128 => {
                let bytes = |n: i256| match self {
                    Self::U128 => n.to_parts().0.to_le_bytes(),
                    _ => n.as_i128().to_le_bytes(),
                };
                let values = numbers.iter().map(|n| n.map(bytes));
                Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 16).expect("16 bytes each"))
            }
            Self::Big => Arc::new(numbers.iter().map(|n| n.map(bignum)).collect::<BinaryArray>()),
        };
        Ok(made)
    }

    fn of(self) -> Type {
        match self {
            Self::I128 => Type::Int(super::Int::I128),
            Self::U128 => Type::Int(super::Int::U128),
            Self::Big => Type::BigNum,
        }
    }
}

/// Digits, with or without a sign.
fn is_whole(text: &str) -> bool {
    let text = text.trim();
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// DuckDB's: a header of the count of bytes that follow, with its top bit set, then the size of the number in those
/// bytes, high first. Of a negative number, every bit is flipped.
fn bignum(n: i256) -> Vec<u8> {
    let negative = n < i256::ZERO;
    let size = n.wrapping_abs().to_be_bytes();
    let first = size.iter().position(|b| *b != 0).unwrap_or(size.len() - 1);
    let size = &size[first..];
    let header = (size.len() as u32 | 0x0080_0000).to_be_bytes();
    let made = header[1..].iter().chain(size).copied();
    if negative { made.map(|b| !b).collect() } else { made.collect() }
}

fn of_bignum(bytes: &[u8]) -> Option<i256> {
    let negative = bytes.first()? & 0x80 == 0;
    let bytes: Vec<u8> = if negative { bytes.iter().map(|b| !b).collect() } else { bytes.to_vec() };
    let size = bytes.get(3..)?;
    if size.len() > 32 {
        return None;
    }
    let mut held = [0u8; 32];
    held[32 - size.len()..].copy_from_slice(size);
    let n = i256::from_be_bytes(held);
    if n < i256::ZERO {
        return None;
    }
    Some(if negative { n.wrapping_neg() } else { n })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bignums_as_duckdb_writes_them() {
        assert_eq!(bignum(i256::ZERO), [0x80, 0, 1, 0]);
        assert_eq!(bignum(i256::from_i128(1)), [0x80, 0, 1, 1]);
        assert_eq!(bignum(i256::from_i128(-1)), [0x7F, 0xFF, 0xFE, 0xFE]);
        assert_eq!(bignum(i256::from_i128(256)), [0x80, 0, 2, 1, 0]);
        for n in [0, 1, -1, 255, 256, -256, i128::MAX, i128::MIN + 1] {
            assert_eq!(of_bignum(&bignum(i256::from_i128(n))), Some(i256::from_i128(n)), "{n}");
        }
        let most = Wide::Big.most();
        assert_eq!(of_bignum(&bignum(most)), Some(most));
        assert_eq!(of_bignum(&bignum(most.wrapping_neg())), Some(most.wrapping_neg()));
    }
}
