use arrow::datatypes::{DECIMAL256_MAX_PRECISION, i256};
use fastnum::{D512, U512};
use tokio_postgres::types::{FromSql, Type};

use super::FieldError;

/// Decodes a `numeric` as a whole number of `10^-scale`, which is how Arrow stores a decimal.
pub(super) fn numeric_from_sql(field: &[u8], precision: u8, scale: i8) -> Result<i256, FieldError> {
    let does_not_fit = |value: &str| -> FieldError {
        format!("{value} does not fit in decimal({precision}, {scale})").into()
    };

    // the header has the number of base-10,000 digits that follow it, the power of 10,000 that the
    // first one is multiplied by, the sign, and the number of decimals to display
    let (header, digits) = field.split_first_chunk::<8>().ok_or("invalid numeric")?;
    let [count, weight, sign, _] = [0, 2, 4, 6].map(|start| [header[start], header[start + 1]]);
    let count = u16::from_be_bytes(count);
    let weight = i32::from(i16::from_be_bytes(weight));
    let negative = match u16::from_be_bytes(sign) {
        0x0000 => false,
        0x4000 => true,
        0xc000 => return Err(does_not_fit("NaN")),
        0xd000 | 0xf000 => return Err(does_not_fit("an infinite value")),
        _ => return Err("invalid numeric".into()),
    };
    if digits.len() != 2 * usize::from(count) {
        return Err("invalid numeric".into());
    }

    // fastnum 0.7.5 overflows an i16 when the weight is large, and then decodes 10^65532 as 0 in a
    // release build. Reject values that no decimal here can hold before it sees them. The last
    // digit can end in three zeros.
    let max_digits = i32::from(DECIMAL256_MAX_PRECISION);
    let decimals = 4 * (i32::from(count) - 1 - weight);
    if 4 * weight >= max_digits || decimals - 3 > max_digits {
        return Err(does_not_fit("a value"));
    }

    // fastnum also pads a value to the number of decimals to display, which overflows for a 0 in a
    // numeric(1000,500). Replace that number with the decimals that the digits need.
    let decimals = decimals.max(0);
    let mut field = field.to_vec();
    field[6..8].copy_from_slice(&u16::try_from(decimals)?.to_be_bytes());
    let value = D512::from_sql(&Type::NUMERIC, &field).map_err(|_| does_not_fit("a value"))?;

    let shift = i32::from(scale) - decimals;
    let power = U512::power_of_ten(shift.unsigned_abs());
    let unscaled = if shift >= 0 {
        value.digits().checked_mul(power)
    } else {
        let (quotient, remainder) = value.digits().div_rem(power);
        remainder.is_zero().then_some(quotient)
    };
    let [a, b, c, d, ..] = *unscaled
        .filter(|unscaled| *unscaled < U512::power_of_ten(precision.into()))
        .ok_or_else(|| does_not_fit("a value"))?
        .digits();
    let magnitude = i256::from_parts(
        u128::from(a) | (u128::from(b) << 64),
        i128::from(c) | (i128::from(d) << 64),
    );
    Ok(if negative { -magnitude } else { magnitude })
}
