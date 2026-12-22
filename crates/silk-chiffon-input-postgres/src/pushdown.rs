//! The filters that Postgres can apply instead of DataFusion.

use std::ops::RangeInclusive;

use arrow::datatypes::DataType;
use datafusion::{
    common::ScalarValue,
    logical_expr::{BinaryExpr, Expr, Operator, expr::InList, utils::split_binary},
};
use postgres_protocol::escape::{escape_identifier, escape_literal};

use crate::describe::DescribedSource;

/// The days from 0001-01-01 to 9999-12-31. Postgres rejects the text that Arrow writes for other years.
const FOUR_DIGIT_YEARS: RangeInclusive<i64> = -719_162..=2_932_896;
const DAY_MICROSECONDS: i64 = 86_400_000_000;

/// Returns `filter` as a Postgres condition that is true for the same rows of `source`, or `None` if
/// DataFusion has to apply it.
///
/// A view or a query gets no conditions. Postgres could apply one before the WHERE of the view, and fail
/// on a value that the WHERE excludes. A foreign table gets none either, because another server could
/// apply them with other rules.
pub(crate) fn condition(filter: &Expr, source: &DescribedSource) -> Option<String> {
    if source.relation.as_ref()?.stores_rows {
        translate(filter, source)
    } else {
        None
    }
}

/// DataFusion simplifies a filter before this. A comparison has the column on the left and a literal of
/// the same type on the right, and BETWEEN is two comparisons.
fn translate(filter: &Expr, source: &DescribedSource) -> Option<String> {
    match filter {
        Expr::BinaryExpr(BinaryExpr {
            op: operator @ (Operator::And | Operator::Or),
            ..
        }) => {
            // a long chain is a deep tree, and Postgres limits how deep parentheses can be
            let operands = split_binary(filter, *operator)
                .into_iter()
                .map(|operand| Some(format!("({})", translate(operand, source)?)))
                .collect::<Option<Vec<_>>>()?;
            Some(operands.join(&format!(" {operator} ")))
        }
        Expr::Not(operand) => Some(format!("NOT ({})", translate(operand, source)?)),
        Expr::Column(_) => Some(column(filter, source)?.0),
        Expr::IsNull(operand) => Some(format!("{} IS NULL", column(operand, source)?.0)),
        Expr::IsNotNull(operand) => Some(format!("{} IS NOT NULL", column(operand, source)?.0)),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (name, bytewise_text) = column(left, source)?;
            let is_exact = match op {
                Operator::Eq | Operator::NotEq => true,
                // the collation decides the order of text
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => !bytewise_text,
                _ => false,
            };
            if !is_exact {
                return None;
            }
            Some(format!("{name} {op} {}", literal(right, bytewise_text)?))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let (name, bytewise_text) = column(expr, source)?;
            let literals = list
                .iter()
                .map(|value| literal(value, bytewise_text))
                .collect::<Option<Vec<_>>>()?;
            let not = if *negated { "NOT " } else { "" };
            Some(format!("{name} {not}IN ({})", literals.join(", ")))
        }
        _ => None,
    }
}

/// Returns the quoted name of a column, and its value in `bytewise_text`.
fn column(expression: &Expr, source: &DescribedSource) -> Option<(String, bool)> {
    let Expr::Column(column) = expression else {
        return None;
    };
    let index = source.schema.index_of(&column.name).ok()?;
    Some((escape_identifier(&column.name), source.bytewise_text[index]))
}

/// Returns a literal without a type, which Postgres reads as the type of the column next to it.
///
/// The server's settings do not change its meaning, because a date starts with the year and a timestamp
/// with a time zone has an offset.
fn literal(expression: &Expr, bytewise_text: bool) -> Option<String> {
    let Expr::Literal(value, _) = expression else {
        return None;
    };
    let text = match value {
        // Postgres rejects a statement with a NUL
        ScalarValue::Utf8(Some(text)) if bytewise_text && !text.contains('\0') => text.clone(),
        ScalarValue::Boolean(_)
        | ScalarValue::Int16(_)
        | ScalarValue::Int32(_)
        | ScalarValue::Int64(_)
        | ScalarValue::Decimal128(..)
        | ScalarValue::Decimal256(..) => arrow_text(value)?,
        ScalarValue::Date32(Some(days)) if FOUR_DIGIT_YEARS.contains(&i64::from(*days)) => {
            arrow_text(value)?
        }
        ScalarValue::TimestampMicrosecond(Some(microseconds), zone)
            if FOUR_DIGIT_YEARS.contains(&microseconds.div_euclid(DAY_MICROSECONDS)) =>
        {
            let in_utc = ScalarValue::TimestampMicrosecond(Some(*microseconds), None);
            let offset = if zone.is_some() { "+00" } else { "" };
            format!("{}{offset}", arrow_text(&in_utc)?)
        }
        _ => return None,
    };
    Some(escape_literal(&text))
}

/// Returns a value as Arrow writes it, or `None` for a null.
fn arrow_text(value: &ScalarValue) -> Option<String> {
    match value.cast_to(&DataType::Utf8) {
        Ok(ScalarValue::Utf8(text)) => text,
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Schema, i256};
    use datafusion::{
        common::ScalarValue,
        logical_expr::{cast, ident, lit},
        prelude::lower,
    };
    use tokio_postgres::types::Type;

    use super::*;
    use crate::{describe::Relation, types::arrow_field};

    /// A table with a column for every type whose comparisons can be translated, and some others.
    fn table() -> DescribedSource {
        let columns = [
            ("small", Type::INT2, -1),
            ("id", Type::INT4, -1),
            ("large", Type::INT8, -1),
            ("flag", Type::BOOL, -1),
            ("day", Type::DATE, -1),
            ("created", Type::TIMESTAMP, -1),
            ("updated", Type::TIMESTAMPTZ, -1),
            // numeric(12,2)
            ("price", Type::NUMERIC, 786_438),
            ("total", Type::NUMERIC, -1),
            ("label", Type::TEXT, -1),
            ("Unit \"List\" Name", Type::VARCHAR, -1),
            ("any_case", Type::TEXT, -1),
            ("padded", Type::BPCHAR, -1),
            ("ratio", Type::FLOAT8, -1),
        ];
        let fields = columns
            .iter()
            .map(|(name, postgres_type, modifier)| {
                arrow_field(name, postgres_type, *modifier, true).unwrap()
            })
            .collect::<Vec<_>>();
        DescribedSource {
            schema: Arc::new(Schema::new(fields)),
            types: columns.iter().map(|column| column.1.clone()).collect(),
            bytewise_text: columns
                .iter()
                .map(|column| matches!(column.0, "label" | "Unit \"List\" Name"))
                .collect(),
            relation: Some(Relation {
                kind: 'r',
                pages: 1,
                can_select_table: true,
                has_children: false,
                stores_rows: true,
                server_version: 140_000,
            }),
        }
    }

    fn date(days: i32) -> Expr {
        lit(ScalarValue::Date32(Some(days)))
    }

    fn timestamp(microseconds: i64, zone: Option<&str>) -> Expr {
        let zone = zone.map(Into::into);
        lit(ScalarValue::TimestampMicrosecond(Some(microseconds), zone))
    }

    #[test]
    fn comparisons_have_literals_of_the_type_of_their_column() {
        let price = |cents| lit(ScalarValue::Decimal128(Some(cents), 12, 2));
        let total = lit(ScalarValue::Decimal256(Some(i256::from_i128(-15)), 76, 38));
        let last_moment = 253_402_300_799_999_999;
        for (filter, expected) in [
            (ident("small").eq(lit(i16::MIN)), r#""small" = '-32768'"#),
            (ident("id").not_eq(lit(5)), r#""id" != '5'"#),
            (
                ident("large").lt(lit(i64::MIN)),
                r#""large" < '-9223372036854775808'"#,
            ),
            (ident("day").lt_eq(date(19_782)), r#""day" <= '2024-02-29'"#),
            (ident("day").gt(date(-719_162)), r#""day" > '0001-01-01'"#),
            (ident("day").gt(date(2_932_896)), r#""day" > '9999-12-31'"#),
            (
                ident("created").gt_eq(timestamp(-1, None)),
                r#""created" >= '1969-12-31T23:59:59.999999'"#,
            ),
            (
                ident("updated").eq(timestamp(0, Some("UTC"))),
                r#""updated" = '1970-01-01T00:00:00+00'"#,
            ),
            (
                ident("updated").eq(timestamp(last_moment, Some("UTC"))),
                r#""updated" = '9999-12-31T23:59:59.999999+00'"#,
            ),
            (ident("price").gt(price(-12)), r#""price" > '-0.12'"#),
            (
                ident("total").gt(total),
                r#""total" > '-0.00000000000000000000000000000000000015'"#,
            ),
            (ident("label").eq(lit("naïve")), r#""label" = 'naïve'"#),
            (ident("label").not_eq(lit("")), r#""label" != ''"#),
            (
                ident("id").in_list(vec![lit(1), lit(-2)], false),
                r#""id" IN ('1', '-2')"#,
            ),
            (
                ident("label").in_list(vec![lit("a"), lit("b")], true),
                r#""label" NOT IN ('a', 'b')"#,
            ),
            (ident("ratio").is_null(), r#""ratio" IS NULL"#),
            (ident("padded").is_not_null(), r#""padded" IS NOT NULL"#),
        ] {
            let sql = condition(&filter, &table());
            assert_eq!(sql.as_deref(), Some(expected), "{filter}");
        }
    }

    #[test]
    fn boolean_operators_keep_their_operands_together() {
        let (a, b) = (ident("id").gt(lit(5)), ident("large").is_null());
        let c = ident("flag");
        for (filter, expected) in [
            (c.clone(), r#""flag""#),
            (!c.clone(), r#"NOT ("flag")"#),
            (
                a.clone().and(b.clone().or(c.clone())),
                r#"("id" > '5') AND (("large" IS NULL) OR ("flag"))"#,
            ),
            (
                !a.clone().or(b.clone()),
                r#"NOT (("id" > '5') OR ("large" IS NULL))"#,
            ),
            // Postgres limits how deep parentheses can be
            (
                a.or(b).or(c),
                r#"("id" > '5') OR ("large" IS NULL) OR ("flag")"#,
            ),
        ] {
            let sql = condition(&filter, &table());
            assert_eq!(sql.as_deref(), Some(expected), "{filter}");
        }
    }

    #[test]
    fn names_and_text_are_quoted() {
        let filter = ident("Unit \"List\" Name").eq(lit("it's \\ here'); --"));
        let expected = r#""Unit ""List"" Name" =  E'it''s \\ here''); --'"#;
        assert_eq!(condition(&filter, &table()).as_deref(), Some(expected));
    }

    #[test]
    fn filters_that_postgres_could_answer_differently_stay_in_datafusion() {
        let translated = ident("id").eq(lit(5));
        let not_translated = ident("ratio").eq(lit(0.0));
        for filter in [
            // Postgres ignores the trailing spaces of a char(n)
            ident("padded").eq(lit("a")),
            // a collation can make two texts with different bytes equal
            ident("any_case").eq(lit("a")),
            ident("any_case").in_list(vec![lit("a"), lit("b")], false),
            // a collation decides the order of texts
            ident("label").lt(lit("a")),
            ident("label").gt_eq(lit("a")),
            ident("label").like(lit("a%")),
            // Postgres has no text with a NUL, and rejects the whole statement
            ident("label").not_eq(lit("a\0")),
            // a NaN with a sign is above all numbers in Postgres, and below them in Arrow
            not_translated.clone(),
            ident("ratio").gt(lit(f64::NAN)),
            cast(ident("id"), DataType::Int64).eq(lit(5_i64)),
            lower(ident("label")).eq(lit("a")),
            (ident("id") + lit(1)).eq(lit(5)),
            ident("small").eq(ident("small")),
            ident("id").eq(lit(ScalarValue::Int32(None))),
            ident("id").in_list(vec![lit(5), lit(ScalarValue::Int32(None))], true),
            // the years before 1 and after 9999 are not written as four digits
            ident("day").gt(date(-719_163)),
            ident("day").lt(date(2_932_897)),
            ident("created").lt(timestamp(253_402_300_800_000_000, None)),
            !not_translated.clone(),
            translated.clone().and(not_translated.clone()),
            translated.clone().or(not_translated),
        ] {
            assert_eq!(condition(&filter, &table()), None, "{filter}");
        }

        let view = DescribedSource {
            relation: table().relation.map(|table| Relation {
                stores_rows: false,
                ..table
            }),
            ..table()
        };
        let query = DescribedSource {
            relation: None,
            ..table()
        };
        for source in [view, query] {
            assert_eq!(condition(&translated, &source), None);
        }
    }
}
