use arrow::{array::ArrowNativeTypeOp, datatypes::DecimalType};

use super::FieldError;

/// Decodes a `numeric` as a whole number of `10^-scale`, which is how Arrow stores a decimal.
pub(super) fn numeric_from_sql<T>(
    field: &[u8],
    precision: u8,
    scale: i8,
) -> Result<T::Native, FieldError>
where
    T: DecimalType<Native: From<i128>>,
{
    let does_not_fit = |value: &str| -> FieldError {
        format!("{value} does not fit in decimal({precision}, {scale})").into()
    };

    // the header has the number of base-10,000 digits that follow it, the power of 10,000 that the
    // first one is multiplied by, the sign, and the number of decimals to display
    let (header, digits) = field.split_first_chunk::<8>().ok_or("invalid numeric")?;
    let [count, weight, sign, _] = [0, 2, 4, 6].map(|start| [header[start], header[start + 1]]);
    let negative = match u16::from_be_bytes(sign) {
        0x0000 => false,
        0x4000 => true,
        0xc000 => return Err(does_not_fit("NaN")),
        0xd000 | 0xf000 => return Err(does_not_fit("an infinite value")),
        _ => return Err("invalid numeric".into()),
    };
    if digits.len() != 2 * usize::from(u16::from_be_bytes(count)) {
        return Err("invalid numeric".into());
    }

    // the power of ten that the next digit is multiplied by in the result
    let mut exponent = 4 * i32::from(i16::from_be_bytes(weight)) + i32::from(scale);
    let mut magnitude = T::Native::ZERO;
    // arithmetic on an i256 is slow, and nine digits always fit in an i128
    for group in digits.as_chunks().0.chunks(9) {
        let mut group_value = 0_i128;
        let mut group_power = 1_i128;
        for digit in group {
            let digit = i32::from(u16::from_be_bytes(*digit));
            // the part of the digit below 10^-scale has to be zero
            let below_scale = 10_i32.pow(exponent.clamp(-4, 0).unsigned_abs());
            if digit % below_scale != 0 {
                return Err(does_not_fit("a value"));
            }
            let power = i128::from(10_000 / below_scale);
            group_value = group_value * power + i128::from(digit / below_scale);
            group_power *= power;
            exponent -= 4;
        }
        magnitude = magnitude
            .mul_checked(group_power.into())
            .and_then(|magnitude| magnitude.add_checked(group_value.into()))
            .map_err(|_| does_not_fit("a value"))?;
    }

    // Put back the trailing zeros that Postgres leaves out. MAX_PRECISION of them is enough, because
    // that many already make any value except 0 too large.
    let zeros = usize::try_from(exponent + 4)
        .unwrap_or(0)
        .min(T::MAX_PRECISION.into());
    let power_of_ten = T::MAX_FOR_EACH_PRECISION[zeros].add_wrapping(T::Native::ONE);
    let magnitude = magnitude
        .mul_checked(power_of_ten)
        .map_err(|_| does_not_fit("a value"))?;
    if !T::is_valid_decimal_precision(magnitude, precision) {
        return Err(does_not_fit("a value"));
    }
    Ok(if negative {
        magnitude.neg_wrapping()
    } else {
        magnitude
    })
}
