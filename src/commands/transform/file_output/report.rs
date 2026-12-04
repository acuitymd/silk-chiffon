//! Storage-neutral reporting for completed file outputs.

use std::collections::BTreeMap;

use arrow::array::ArrayRef;
use arrow::util::display::ArrayFormatter;
use arrow_schema::{Schema, SchemaRef};
use serde::Serialize;
use serde_json::Value;
use tabled::{builder::Builder, settings::Style};

use super::partition_runs::PartitionValues;

/// One file sink completion with its partition identity.
#[derive(Debug, Clone, Serialize)]
pub(in crate::commands::transform) struct CompletedFileOutput {
    pub(in crate::commands::transform) durable_locations: Vec<String>,
    pub(in crate::commands::transform) rows_written: u64,
    pub(in crate::commands::transform) bytes_written: u64,
    /// Lowercase hexadecimal digests selected with `--output-hash`, keyed by algorithm name.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(in crate::commands::transform) hashes: BTreeMap<&'static str, String>,
    pub(in crate::commands::transform) partition_fields: Vec<PartitionFieldValue>,
}

/// One raw partition field value in `--by` order.
#[derive(Debug, Clone, Serialize)]
pub(in crate::commands::transform) struct PartitionFieldValue {
    pub(in crate::commands::transform) field: String,
    pub(in crate::commands::transform) value: Value,
}

/// Deterministic inventory of outputs completed before success or failure.
#[derive(Clone, Debug)]
pub(in crate::commands::transform) struct FileOutputReport {
    outputs: Vec<CompletedFileOutput>,
    pub(super) schema: Option<SchemaRef>,
}

#[derive(Serialize)]
struct ReportedSchema<'a> {
    fields: Vec<ReportedField<'a>>,
}

#[derive(Serialize)]
struct ReportedField<'a> {
    name: &'a str,
    data_type: Value,
    nullable: bool,
}

impl FileOutputReport {
    pub(in crate::commands::transform) fn new(mut outputs: Vec<CompletedFileOutput>) -> Self {
        for output in &mut outputs {
            output.durable_locations.sort();
        }
        outputs.sort_by(|left, right| left.durable_locations[0].cmp(&right.durable_locations[0]));
        Self {
            outputs,
            schema: None,
        }
    }

    pub(in crate::commands::transform) fn outputs(&self) -> &[CompletedFileOutput] {
        &self.outputs
    }

    pub(in crate::commands::transform) fn to_json(
        &self,
        include_outputs: bool,
        include_schema: bool,
    ) -> serde_json::Result<String> {
        #[derive(Serialize)]
        struct WithSchema<'a> {
            schema: Option<ReportedSchema<'a>>,
            outputs: &'a [CompletedFileOutput],
        }

        if include_schema {
            let schema = self.schema.as_deref().map(reported_schema).transpose()?;
            if include_outputs {
                serde_json::to_string_pretty(&WithSchema {
                    schema,
                    outputs: &self.outputs,
                })
            } else {
                serde_json::to_string_pretty(&schema)
            }
        } else {
            serde_json::to_string_pretty(&self.outputs)
        }
    }

    pub(in crate::commands::transform) fn schema_text(&self) -> serde_json::Result<String> {
        let Some(schema) = self.schema.as_deref() else {
            return Ok("Schema unavailable".to_owned());
        };
        let mut builder = Builder::default();
        builder.push_record(["Name", "Type", "Nullable"]);
        for field in reported_schema(schema)?.fields {
            let data_type = match field.data_type {
                Value::String(name) => name,
                data_type => data_type.to_string(),
            };
            builder.push_record([field.name.to_owned(), data_type, field.nullable.to_string()]);
        }
        Ok(builder.build().with(Style::rounded()).to_string())
    }
}

fn reported_schema(schema: &Schema) -> serde_json::Result<ReportedSchema<'_>> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let mut data_type = serde_json::to_value(field.data_type())?;
            retain_reported_field_properties(&mut data_type);
            Ok(ReportedField {
                name: field.name(),
                data_type,
                nullable: field.is_nullable(),
            })
        })
        .collect::<serde_json::Result<_>>()?;
    Ok(ReportedSchema { fields })
}

// Arrow's type representation embeds serialized fields for nested types.
fn retain_reported_field_properties(value: &mut Value) {
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(object) => {
                if object.contains_key("data_type") {
                    object
                        .retain(|key, _| matches!(key.as_str(), "name" | "data_type" | "nullable"));
                }
                pending.extend(object.values_mut());
            }
            Value::Array(values) => pending.extend(values),
            _ => {}
        }
    }
}

pub(super) fn partition_field_values(
    values: &PartitionValues,
    column_order: &[String],
) -> Vec<PartitionFieldValue> {
    column_order
        .iter()
        .filter_map(|col| {
            values.get(col).map(|arr| PartitionFieldValue {
                field: col.clone(),
                value: array_to_json_value(arr),
            })
        })
        .collect()
}

/// Format a single-row array as a string for use as a partition key component.
/// This is not the greatest but ArrayRef can't be used as a key in a HashMap
/// and we need that for the low cardinality partition strategy.
pub(super) fn format_scalar_value(arr: Option<&ArrayRef>) -> String {
    match arr {
        Some(arr) if !arr.is_empty() && !arr.is_null(0) => {
            let formatter = ArrayFormatter::try_new(arr.as_ref(), &Default::default());
            match formatter {
                Ok(fmt) => fmt.value(0).to_string(),
                Err(_) => "null".to_string(),
            }
        }
        _ => "null".to_string(),
    }
}

// extracts scalar value from single-row Arrow array and converts to JSON
fn array_to_json_value(arr: &ArrayRef) -> Value {
    use arrow::array::*;
    use arrow::datatypes::DataType;

    if arr.is_empty() {
        return Value::Null;
    }

    if arr.is_null(0) {
        return Value::Null;
    }

    match arr.data_type() {
        DataType::Null => Value::Null,
        DataType::Boolean => {
            let arr = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            Value::Bool(arr.value(0))
        }
        DataType::Int8 => {
            let arr = arr.as_any().downcast_ref::<Int8Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::Int16 => {
            let arr = arr.as_any().downcast_ref::<Int16Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::Int32 => {
            let arr = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::Int64 => {
            let arr = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::UInt8 => {
            let arr = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::UInt16 => {
            let arr = arr.as_any().downcast_ref::<UInt16Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::UInt32 => {
            let arr = arr.as_any().downcast_ref::<UInt32Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::UInt64 => {
            let arr = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::Float32 => {
            let arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            let val = f64::from(arr.value(0));
            serde_json::Number::from_f64(val)
                .map(Value::Number)
                .unwrap_or(Value::Null)
        }
        DataType::Float64 => {
            let arr = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            let val = arr.value(0);
            serde_json::Number::from_f64(val)
                .map(Value::Number)
                .unwrap_or(Value::Null)
        }
        DataType::Utf8 => {
            let arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
            Value::String(arr.value(0).to_string())
        }
        DataType::LargeUtf8 => {
            let arr = arr.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Value::String(arr.value(0).to_string())
        }
        DataType::Date32 => {
            let arr = arr.as_any().downcast_ref::<Date32Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        DataType::Date64 => {
            let arr = arr.as_any().downcast_ref::<Date64Array>().unwrap();
            Value::Number(arr.value(0).into())
        }
        // for other types, convert to string representation
        _ => {
            let formatter = ArrayFormatter::try_new(arr.as_ref(), &Default::default());
            match formatter {
                Ok(fmt) => Value::String(fmt.value(0).to_string()),
                Err(_) => Value::String(format!("<{}>", arr.data_type())),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn reported_schema_keeps_nested_types_and_nullability() {
        let metadata = HashMap::from([("tag".to_owned(), "example".to_owned())]);
        let element = Field::new("item", DataType::Int32, true).with_metadata(metadata.clone());
        let schema = Schema::new_with_metadata(
            vec![Field::new(
                "values",
                DataType::List(Arc::new(element)),
                false,
            )],
            metadata,
        );
        let mut report = FileOutputReport::new(Vec::new());
        report.schema = Some(Arc::new(schema));

        let json: Value = serde_json::from_str(&report.to_json(true, true).unwrap()).unwrap();
        assert_eq!(
            json["schema"],
            serde_json::json!({"fields": [{
                "name": "values",
                "data_type": {"List": {"name": "item", "data_type": "Int32", "nullable": true}},
                "nullable": false,
            }]})
        );
        let text = report.schema_text().unwrap();
        assert!(text.contains(r#""name":"item""#) && text.contains(r#""nullable":true"#));
        assert!(!text.contains("metadata"));
    }

    #[test]
    fn nested_field_cleanup_fits_on_a_small_stack() {
        let field = serde_json::json!({
            "name": "item",
            "data_type": "Int32",
            "nullable": true,
            "metadata": {"tag": "example"},
        });
        let depth = 2_048;
        let nested = (0..depth).fold(field, |value, _| Value::Array(vec![value]));
        let mut cleaned = std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(move || {
                let mut nested = nested;
                retain_reported_field_properties(&mut nested);
                nested
            })
            .unwrap()
            .join()
            .unwrap();
        for _ in 0..depth {
            let Value::Array(mut children) = cleaned else {
                panic!("the nested type must still be an array");
            };
            cleaned = children.pop().unwrap();
        }
        assert_eq!(
            cleaned,
            serde_json::json!({"name": "item", "data_type": "Int32", "nullable": true})
        );
    }

    #[test]
    fn partition_field_values_preserve_order() {
        let mut values: PartitionValues = HashMap::new();
        values.insert(
            "year".to_string(),
            Arc::new(Int32Array::from(vec![2023])) as ArrayRef,
        );
        values.insert(
            "month".to_string(),
            Arc::new(Int32Array::from(vec![12])) as ArrayRef,
        );
        values.insert(
            "region".to_string(),
            Arc::new(StringArray::from(vec!["us-west"])) as ArrayRef,
        );

        let order = vec![
            "region".to_string(),
            "year".to_string(),
            "month".to_string(),
        ];
        let result = partition_field_values(&values, &order);

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].field, "region");
        assert_eq!(result[0].value, Value::String("us-west".to_string()));
        assert_eq!(result[1].field, "year");
        assert_eq!(result[1].value, Value::Number(2023.into()));
        assert_eq!(result[2].field, "month");
        assert_eq!(result[2].value, Value::Number(12.into()));
    }

    #[test]
    fn test_array_to_json_handles_null() {
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![None as Option<i32>]));
        assert_eq!(array_to_json_value(&arr), Value::Null);
    }

    #[test]
    fn test_array_to_json_handles_empty() {
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![] as Vec<i32>));
        assert_eq!(array_to_json_value(&arr), Value::Null);
    }
}
