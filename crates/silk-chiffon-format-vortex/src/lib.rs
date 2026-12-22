//! Vortex format definition for Silk Chiffon.
//!
//! This crate owns Vortex detection, native DataFusion input preparation,
//! output encoding, inspection, and their CLI settings. Hosts compose that
//! behavior through [`definition`] rather than depending on codec internals.
//!
//! One bound transform retains a Vortex session shared by every Vortex input
//! group and output sink in that command. DataFusion's command session remains
//! independently responsible for stores, planning, and execution.

mod args;
mod detection;
mod input;
mod inspection;
mod output;
#[cfg(test)]
mod test_support;

use std::sync::Arc;

use datafusion::{catalog::TableProvider, prelude::SessionContext};
use silk_chiffon_core::{
    FileInputGroup, FormatDefinition, FormatFuture, InspectionDefinition, SinkBinding,
    SinkBindingConfig, TransformDefinition,
};

use args::{InspectionArgs, TransformState};

/// Returns the immutable Vortex definition registered by a host application.
pub fn definition() -> FormatDefinition {
    FormatDefinition::builder("vortex", "Vortex")
        .extensions(["vortex"])
        .detector(detection::detect)
        .detection_priority(2)
        .transform(
            TransformDefinition::with_args::<TransformState>()
                .input_provider(create_provider)
                .sink(bind_output)
                .build(),
        )
        .inspection(InspectionDefinition::with_args::<InspectionArgs>(
            inspection::inspect,
        ))
        .build()
}

fn create_provider<'a>(
    group: &'a FileInputGroup,
    session: &'a SessionContext,
    state: &'a TransformState,
) -> FormatFuture<'a, Arc<dyn TableProvider>> {
    Box::pin(input::create_provider(group, session, state.session()))
}

fn bind_output<'a>(
    config: &'a SinkBindingConfig,
    state: &'a TransformState,
) -> FormatFuture<'a, Box<dyn SinkBinding>> {
    Box::pin(output::bind(config, state))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use arrow::{
        array::{FixedSizeBinaryArray, RecordBatch, StringArray},
        compute::{cast, concat_batches},
        datatypes::{DataType, Field, Schema},
    };
    use clap::{Arg, Command};
    use silk_chiffon_core::{FormatInputVariant, OpenSinkMode};
    use silk_chiffon_test_support::prepared_local_output_target;

    use super::*;
    use crate::test_support::{guard, object_with};

    #[test]
    fn definition_exposes_the_complete_registered_contract() {
        let definition = definition();
        assert_eq!(definition.name(), "vortex");
        assert_eq!(definition.display_name(), "Vortex");
        assert_eq!(definition.extensions(), ["vortex"]);
        assert!(definition.has_detector());
        assert!(definition.has_input_provider());
        assert!(definition.has_sink());
        assert!(definition.has_inspector());

        let registry = silk_chiffon_core::FormatRegistry::builder()
            .register(definition)
            .build()
            .unwrap();
        let help = registry
            .augment_transform_args(Command::new("test").arg(Arg::new("sort_by").long("sort-by")))
            .render_long_help()
            .to_string();
        assert!(help.contains("--vortex-record-batch-size"));
    }

    // `vortex` supports arrow.json only through its default `parquet-variant` feature
    #[tokio::test]
    async fn json_and_uuid_columns_keep_their_extension_types() {
        let _guard = guard().await;
        let extension = |name: &str, data_type, extension: &str| {
            Field::new(name, data_type, true).with_metadata([("ARROW:extension:name", extension)])
        };
        let schema = Arc::new(Schema::new(vec![
            extension("document", DataType::Utf8, "arrow.json"),
            extension("id", DataType::FixedSizeBinary(16), "arrow.uuid"),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some(r#"{"a": 1}"#), None])),
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                        [Some([7; 16]), None].into_iter(),
                        16,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let registry = silk_chiffon_core::FormatRegistry::builder()
            .register(definition())
            .build()
            .unwrap();
        let matches = registry
            .augment_transform_args(Command::new("test"))
            .get_matches_from(["test"]);
        let bindings = registry.bind_transform(&matches).unwrap();
        let vortex = bindings.get("vortex").unwrap();

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("output.vortex");
        let config =
            SinkBindingConfig::new(NonZeroUsize::MIN, OpenSinkMode::OneAtATime, Vec::new());
        let mut sink = vortex
            .bind_sink(&config)
            .await
            .unwrap()
            .open_sink(prepared_local_output_target(&path), Arc::clone(&schema))
            .await
            .unwrap();
        sink.write_batch(batch.clone()).await.unwrap();
        sink.finish().await.unwrap();

        let session = SessionContext::new();
        let provider = vortex
            .create_input_provider(
                &[object_with(std::fs::read(&path).unwrap()).await],
                FormatInputVariant::named("file", "file"),
                &session,
            )
            .await
            .unwrap();
        let batches = session
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let read = concat_batches(&batches[0].schema(), &batches).unwrap();

        for (index, field) in schema.fields().iter().enumerate() {
            assert_eq!(
                read.schema().field(index).extension_type_name(),
                field.extension_type_name()
            );
            // Vortex returns strings as views
            let values = cast(read.column(index), field.data_type()).unwrap();
            assert_eq!(&values, batch.column(index));
        }
    }
}
