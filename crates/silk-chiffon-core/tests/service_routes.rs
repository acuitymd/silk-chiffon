use std::sync::Arc;

use anyhow::{Result, bail, ensure};
use arrow::{
    array::{Int32Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use clap::{Args, Command};
use datafusion::{
    catalog::TableProvider,
    datasource::MemTable,
    error::DataFusionError,
    physical_plan::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter},
    prelude::SessionContext,
};
use futures::{TryStreamExt, future::BoxFuture};
use silk_chiffon_core::{ServiceInputDefinition, ServiceOutputDefinition, SinkCompletion};
use silk_chiffon_storage::{ObjectDigests, UploadedObject};
use url::Url;

#[derive(Args)]
struct InputArgs {
    #[arg(long)]
    service_input_marker: usize,
}

#[derive(Args)]
struct OutputArgs {
    #[arg(long)]
    service_output_marker: usize,
}

fn create_provider<'a>(
    reference: &'a str,
    session: &'a SessionContext,
    state: &'a InputArgs,
) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
    Box::pin(async move {
        ensure!(reference == "svc-in://project/table");
        ensure!(state.service_input_marker == 17);
        ensure!(session.state().config_options().execution.target_partitions == 3);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?) as Arc<dyn TableProvider>)
    })
}

fn consume_output<'a>(
    target: &'a str,
    stream: SendableRecordBatchStream,
    state: &'a OutputArgs,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        ensure!(target == "svc-out://project/table?mode=replace");
        ensure!(state.service_output_marker == 23);
        let batches = stream.try_collect::<Vec<_>>().await?;
        ensure!(batches.iter().map(RecordBatch::num_rows).sum::<usize>() == 3);
        Ok(())
    })
}

#[test]
fn service_input_keeps_typed_state_with_its_provider_function() {
    let definition = ServiceInputDefinition::with_args::<InputArgs>(create_provider)
        .name("test-input")
        .schemes(["svc-in"])
        .build()
        .unwrap();
    let matches = definition
        .augment_args(Command::new("test"))
        .try_get_matches_from(["test", "--service-input-marker", "17"])
        .unwrap();
    let binding = definition.bind(&matches).unwrap();
    let session = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new().with_target_partitions(3),
    );

    let provider = futures::executor::block_on(
        binding.create_input_provider("svc-in://project/table", &session),
    )
    .unwrap();

    assert_eq!(definition.name(), "test-input");
    assert_eq!(definition.schemes(), ["svc-in"]);
    assert_eq!(provider.schema().field(0).name(), "value");
}

fn fail_to_create_provider<'a>(
    _reference: &'a str,
    _session: &'a SessionContext,
    _state: &'a (),
) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
    Box::pin(async { bail!("no such table") })
}

/// Returns the reference as the error for a failed provider prints it.
fn printed_reference(reference: &str) -> String {
    let definition = ServiceInputDefinition::without_args(fail_to_create_provider)
        .name("test-input")
        .schemes(["svc"])
        .build()
        .unwrap();
    let matches = Command::new("test").get_matches_from(["test"]);
    let error = futures::executor::block_on(
        definition
            .bind(&matches)
            .unwrap()
            .create_input_provider(reference, &SessionContext::new()),
    )
    .unwrap_err();

    let printed = error.to_string();
    let reference = printed
        .strip_prefix("service input \"test-input\" failed to create a provider for \"")
        .and_then(|printed| printed.strip_suffix("\": no such table"))
        .unwrap_or_else(|| panic!("unexpected message: {printed}"));
    // the host prints errors with their debug output too
    assert!(format!("{error:?}").contains(reference));
    reference.to_owned()
}

#[test]
fn provider_errors_print_references_without_their_passwords() {
    for (reference, printed) in [
        // printed as written, not as the parsed URL
        (
            "svc://reader@db.example.com:5432/sales/../t@ble?sslmode=require",
            "svc://reader@db.example.com:5432/sales/../t@ble?sslmode=require",
        ),
        (
            "bqs:///projects/example.com:project/datasets/dataset/tables/table?location=US",
            "bqs:///projects/example.com:project/datasets/dataset/tables/table?location=US",
        ),
        (
            "svc://reader:hunter2@db.example.com/sales?sslmode=require",
            "svc://reader:REDACTED@db.example.com/sales?sslmode=require",
        ),
        (
            "svc://db.example.com/sales?sslmode=require&password=hunter2",
            "svc://db.example.com/sales",
        ),
        // the URL is invalid, because 99999 is not a port, but the `@` still ends the user part
        (
            "svc://reader:p@ss@db.example.com:99999/sales#x",
            "svc://reader:REDACTED@db.example.com:99999/sales#x",
        ),
        (
            "svc://db.example.com:99999/sales?Password=hunter2",
            "svc://db.example.com:99999/sales",
        ),
        // libpq ends the user part at the first `@` that no `/` precedes, so `?` and `#` are in the password
        (
            "postgresql://reader:pa?ss@db.example.com/sales",
            "postgresql://reader:REDACTED@db.example.com/sales",
        ),
        (
            "postgres://reader:secret#1@db.example.com/sales/public/orders",
            "postgres://reader:REDACTED@db.example.com/sales/public/orders",
        ),
        // without an `@`, the URL standard reads a host and a port, and no password
        ("s3://bucket:99999/x", "s3://bucket:99999/x"),
    ] {
        assert_eq!(printed_reference(reference), printed);
    }
}

#[test]
fn service_output_keeps_typed_state_with_its_consumer() {
    let definition = ServiceOutputDefinition::with_args::<OutputArgs>(consume_output)
        .name("test-output")
        .schemes(["svc-out"])
        .build()
        .unwrap();
    let matches = definition
        .augment_args(Command::new("test"))
        .try_get_matches_from(["test", "--service-output-marker", "23"])
        .unwrap();
    let binding = definition.bind(&matches).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let stream = Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter([Ok::<_, DataFusionError>(batch)]),
    ));

    futures::executor::block_on(binding.consume("svc-out://project/table?mode=replace", stream))
        .unwrap();

    assert_eq!(definition.name(), "test-output");
    assert_eq!(definition.schemes(), ["svc-out"]);
}

#[test]
fn sink_completion_always_has_a_durable_location() {
    let first = Url::parse("file:///tmp/one.arrow").unwrap();
    let second = Url::parse("file:///tmp/two.arrow").unwrap();
    let completion = SinkCompletion::new(
        UploadedObject::new(first.clone(), 4, ObjectDigests::default()),
        [UploadedObject::new(
            second.clone(),
            5,
            ObjectDigests::default(),
        )],
        9,
    );

    assert_eq!(
        completion.durable_locations().collect::<Vec<_>>(),
        [&first, &second]
    );
    assert_eq!(completion.rows_written(), 9);
}
