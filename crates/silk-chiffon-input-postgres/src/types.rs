//! The Arrow field for each Postgres column.

use std::sync::Arc;

use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE, DataType, Field,
    IntervalUnit, TimeUnit,
};
use arrow_schema::extension::{Json, Uuid};
use datafusion::common::DataFusionError;
use postgres_protocol::escape::escape_identifier;
use thiserror::Error;
use tokio_postgres::types::{Kind, Type};

#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error(
    "column {column:?} has the unsupported type {postgres_type}; cast it in --postgres-query, for example {}::text",
    escape_identifier(.column)
)]
pub(crate) struct UnsupportedType {
    column: String,
    postgres_type: String,
}

impl From<UnsupportedType> for DataFusionError {
    fn from(error: UnsupportedType) -> Self {
        Self::Plan(error.to_string())
    }
}

/// Returns the Arrow field for a Postgres column.
///
/// `type_modifier` comes from Postgres's description of the column, and holds the precision and scale
/// of a `numeric`. For an array, it applies to the elements.
pub(crate) fn arrow_field(
    name: &str,
    postgres_type: &Type,
    type_modifier: i32,
    nullable: bool,
) -> Result<Field, UnsupportedType> {
    supported_field(name, postgres_type, type_modifier, nullable).ok_or_else(|| UnsupportedType {
        column: name.to_owned(),
        postgres_type: postgres_type.to_string(),
    })
}

fn supported_field(
    name: &str,
    postgres_type: &Type,
    type_modifier: i32,
    nullable: bool,
) -> Option<Field> {
    let data_type = match *postgres_type {
        Type::BOOL => DataType::Boolean,
        Type::INT2 => DataType::Int16,
        Type::INT4 => DataType::Int32,
        Type::INT8 => DataType::Int64,
        Type::FLOAT4 => DataType::Float32,
        Type::FLOAT8 => DataType::Float64,
        Type::NUMERIC => decimal(type_modifier),
        Type::BYTEA => DataType::Binary,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => DataType::Utf8,
        Type::JSON | Type::JSONB => {
            let field = Field::new(name, DataType::Utf8, nullable);
            return Some(field.with_extension_type(Json::default()));
        }
        Type::UUID => {
            let field = Field::new(name, DataType::FixedSizeBinary(16), nullable);
            return Some(field.with_extension_type(Uuid));
        }
        Type::DATE => DataType::Date32,
        Type::TIME => DataType::Time64(TimeUnit::Microsecond),
        Type::TIMESTAMP => DataType::Timestamp(TimeUnit::Microsecond, None),
        Type::TIMESTAMPTZ => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        Type::INTERVAL => DataType::Interval(IntervalUnit::MonthDayNano),
        _ => match postgres_type.kind() {
            Kind::Enum(_) => DataType::Utf8,
            Kind::Domain(base) => return supported_field(name, base, type_modifier, nullable),
            Kind::Array(element) => {
                let item = Field::LIST_FIELD_DEFAULT_NAME;
                DataType::List(Arc::new(supported_field(
                    item,
                    element,
                    type_modifier,
                    true,
                )?))
            }
            _ => return None,
        },
    };
    Some(Field::new(name, data_type, nullable))
}

/// Returns a decimal that holds every value of a `numeric`, up to Arrow's limit of 76 digits.
fn decimal(type_modifier: i32) -> DataType {
    if type_modifier < 0 {
        return DataType::Decimal256(DECIMAL256_MAX_PRECISION, 38);
    }
    // numeric_typmod_precision and numeric_typmod_scale in the Postgres source
    let modifier = type_modifier - 4;
    let declared_precision = modifier >> 16;
    let declared_scale = ((modifier & 0x7ff) ^ 0x400) - 0x400;

    // a negative scale adds whole digits, and a scale above the precision adds leading decimals
    let precision = (declared_precision - declared_scale.min(0)).max(declared_scale);
    let precision = u8::try_from(precision)
        .unwrap_or(u8::MAX)
        .min(DECIMAL256_MAX_PRECISION);
    let scale = i8::try_from(declared_scale.max(0))
        .unwrap_or(i8::MAX)
        .min(DECIMAL256_MAX_SCALE);
    if precision <= DECIMAL128_MAX_PRECISION {
        DataType::Decimal128(precision, scale)
    } else {
        DataType::Decimal256(precision, scale)
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType::{Decimal128, Decimal256};

    use super::*;

    #[test]
    fn numerics_map_to_decimals_that_hold_every_declared_value() {
        // the modifiers are from pg_attribute, as printed by decode/fixtures/capture.sql
        for (declared, type_modifier, expected) in [
            ("(12,2)", 786_438, Decimal128(12, 2)),
            ("(38,18)", 2_490_390, Decimal128(38, 18)),
            ("(50,10)", 3_276_814, Decimal256(50, 10)),
            ("(76,38)", 4_980_778, Decimal256(76, 38)),
            ("(5,-2)", 329_730, Decimal128(7, 0)),
            ("(3,-6)", 198_654, Decimal128(9, 0)),
            ("(3,5)", 196_617, Decimal128(5, 5)),
            ("(100,50)", 6_553_654, Decimal256(76, 50)),
            ("(1000,500)", 65_536_504, Decimal256(76, 76)),
            ("", -1, Decimal256(76, 38)),
        ] {
            let field = arrow_field("amount", &Type::NUMERIC, type_modifier, true).unwrap();
            assert_eq!(field.data_type(), &expected, "numeric{declared}");
        }
    }

    #[test]
    fn json_and_uuid_have_extension_types_in_columns_and_arrays() {
        for (postgres_type, array_type, extension) in [
            (Type::JSON, Type::JSON_ARRAY, "arrow.json"),
            (Type::JSONB, Type::JSONB_ARRAY, "arrow.json"),
            (Type::UUID, Type::UUID_ARRAY, "arrow.uuid"),
        ] {
            let field = arrow_field("value", &postgres_type, -1, false).unwrap();
            assert_eq!(field.extension_type_name(), Some(extension));

            let array = arrow_field("values", &array_type, -1, false).unwrap();
            let DataType::List(item) = array.data_type() else {
                panic!("expected a list, got {array}");
            };
            assert_eq!(item.extension_type_name(), Some(extension));
        }
    }

    #[test]
    fn unsupported_types_are_errors_with_a_working_cast() {
        let composite = Type::new(
            "address".to_owned(),
            0,
            Kind::Composite(Vec::new()),
            "public".to_owned(),
        );
        for (postgres_type, name) in [
            (Type::POINT, "point"),
            (Type::POINT_ARRAY, "_point"),
            (composite, "address"),
        ] {
            let error = arrow_field("home \"base\"", &postgres_type, -1, true).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!(
                    r#"column "home \"base\"" has the unsupported type {name}; cast it in --postgres-query, for example "home ""base"""::text"#
                )
            );
        }
    }
}
