//! Storage-neutral reporting for completed file outputs.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use arrow::array::ArrayRef;
use arrow::util::display::ArrayFormatter;
use arrow_schema::{DataType, Schema};
use serde::Serialize;
use serde_json::Value;
use silk_chiffon_storage::GcsUploadInfo;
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
    #[serde(skip)]
    pub(in crate::commands::transform) gcs: Option<GcsUploadInfo>,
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
    pub(super) schema: Option<ReportedSchema>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct ReportedSchema {
    fields: Vec<ReportedField>,
}

#[derive(Clone, Debug, Serialize)]
struct ReportedField {
    name: String,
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
        include_gcs: bool,
    ) -> serde_json::Result<String> {
        #[derive(Serialize)]
        struct ListedOutput<'a> {
            #[serde(flatten)]
            output: &'a CompletedFileOutput,
            #[serde(skip_serializing_if = "Option::is_none")]
            gcs_generation: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            gcs_etag: Option<&'a str>,
        }

        #[derive(Serialize)]
        struct WithSchema<'a> {
            schema: Option<&'a ReportedSchema>,
            outputs: Vec<ListedOutput<'a>>,
        }

        let outputs = || {
            self.outputs
                .iter()
                .map(|output| {
                    let gcs = if include_gcs {
                        output.gcs.as_ref()
                    } else {
                        None
                    };
                    ListedOutput {
                        output,
                        gcs_generation: gcs.and_then(|info| info.generation.as_deref()),
                        gcs_etag: gcs.and_then(|info| info.etag.as_deref()),
                    }
                })
                .collect::<Vec<_>>()
        };
        if include_schema {
            if include_outputs {
                serde_json::to_string_pretty(&WithSchema {
                    schema: self.schema.as_ref(),
                    outputs: outputs(),
                })
            } else {
                serde_json::to_string_pretty(&self.schema)
            }
        } else {
            serde_json::to_string_pretty(&outputs())
        }
    }

    pub(in crate::commands::transform) fn schema_text(&self) -> String {
        let Some(schema) = &self.schema else {
            return "Schema unavailable".to_owned();
        };
        let mut builder = Builder::default();
        builder.push_record(["Name", "Type", "Nullable"]);
        for field in &schema.fields {
            let data_type = match &field.data_type {
                Value::String(name) => name.clone(),
                data_type => data_type.to_string(),
            };
            builder.push_record([field.name.clone(), data_type, field.nullable.to_string()]);
        }
        builder.build().with(Style::rounded()).to_string()
    }
}

impl ReportedSchema {
    pub(super) fn from_arrow(schema: &Schema) -> Result<Self> {
        validate_schema_depth(schema)?;
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let mut data_type = serde_json::to_value(field.data_type())?;
                retain_reported_field_properties(&mut data_type);
                Ok(ReportedField {
                    name: field.name().clone(),
                    data_type,
                    nullable: field.is_nullable(),
                })
            })
            .collect::<serde_json::Result<_>>()?;
        Ok(Self { fields })
    }
}

// The writer's schema conversion and Arrow's Serde implementation both recurse.
const MAX_REPORTED_TYPE_DEPTH: usize = 32;

pub(super) fn validate_schema_depth(schema: &Schema) -> Result<()> {
    let mut pending: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| (field.data_type(), 0))
        .collect();
    while let Some((data_type, depth)) = pending.pop() {
        if depth > MAX_REPORTED_TYPE_DEPTH {
            bail!(
                "output schema exceeds the listing limit of {MAX_REPORTED_TYPE_DEPTH} nested type levels"
            );
        }
        let child_depth = depth + 1;
        match data_type {
            DataType::List(field)
            | DataType::ListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::LargeList(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _) => pending.push((field.data_type(), child_depth)),
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(|field| (field.data_type(), child_depth)));
            }
            DataType::Union(fields, _) => {
                pending.extend(
                    fields
                        .iter()
                        .map(|(_, field)| (field.data_type(), child_depth)),
                );
            }
            DataType::Dictionary(keys, values) => {
                pending.push((keys.as_ref(), child_depth));
                pending.push((values.as_ref(), child_depth));
            }
            DataType::RunEndEncoded(run_ends, values) => {
                pending.push((run_ends.data_type(), child_depth));
                pending.push((values.data_type(), child_depth));
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Timestamp(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
            | DataType::Interval(_)
            | DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _) => {}
        }
    }
    Ok(())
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
    use arrow::datatypes::Field;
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
        report.schema = Some(ReportedSchema::from_arrow(&schema).unwrap());

        let json: Value =
            serde_json::from_str(&report.to_json(true, true, false).unwrap()).unwrap();
        assert_eq!(
            json["schema"],
            serde_json::json!({"fields": [{
                "name": "values",
                "data_type": {"List": {"name": "item", "data_type": "Int32", "nullable": true}},
                "nullable": false,
            }]})
        );
        let text = report.schema_text();
        assert!(text.contains(r#""name":"item""#) && text.contains(r#""nullable":true"#));
        assert!(!text.contains("metadata"));
    }

    #[test]
    fn gcs_upload_metadata_is_opt_in_and_preserves_large_generations() {
        let report = FileOutputReport::new(vec![CompletedFileOutput {
            durable_locations: vec!["gs://test/out.parquet".to_owned()],
            rows_written: 1,
            bytes_written: 42,
            hashes: BTreeMap::new(),
            partition_fields: Vec::new(),
            gcs: Some(GcsUploadInfo {
                generation: Some("9007199254740993".to_owned()),
                etag: Some("uploaded".to_owned()),
            }),
        }]);

        let plain: Value =
            serde_json::from_str(&report.to_json(true, false, false).unwrap()).unwrap();
        assert!(plain[0].get("gcs_generation").is_none());
        assert!(plain[0].get("gcs_etag").is_none());
        let gcs: Value = serde_json::from_str(&report.to_json(true, false, true).unwrap()).unwrap();
        assert_eq!(gcs[0]["gcs_generation"], "9007199254740993");
        assert_eq!(gcs[0]["gcs_etag"], "uploaded");
    }

    #[test]
    fn schema_listing_rejects_excessive_type_depth_before_serialization() {
        let nested = (0..MAX_REPORTED_TYPE_DEPTH)
            .fold(DataType::Int32, |inner, _| DataType::new_list(inner, true));
        let valid = Schema::new(vec![Field::new("values", nested.clone(), true)]);
        ReportedSchema::from_arrow(&valid).unwrap();

        let too_deep = DataType::new_list(nested, true);
        let invalid = Schema::new(vec![Field::new("values", too_deep, true)]);
        let error = ReportedSchema::from_arrow(&invalid).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("output schema exceeds the listing limit")
        );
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
