//! Postgres table and query input for Silk Chiffon.
//!
//! The host composes this connector through [`definition`]. Reference parsing, connections, and
//! reads remain private to this crate.

mod args;
mod copy_stream;
mod decode;
mod describe;
mod execution;
mod limit;
mod password;
mod provider;
mod pushdown;
mod reference;
mod session;
mod snapshot;
mod tasks;
#[cfg(test)]
mod test_postgres;
mod tls;
mod types;
mod unsupported;

use std::sync::Arc;

use anyhow::Result;
use datafusion::{catalog::TableProvider, prelude::SessionContext};
use futures::future::BoxFuture;
use silk_chiffon_core::ServiceInputDefinition;

use args::PostgresInputArgs;
use password::find_password;
use provider::PostgresTable;
use reference::PostgresReference;
use unsupported::reject_unsupported_types;

/// Returns the Postgres service-input definition registered by a host application.
pub fn definition() -> ServiceInputDefinition {
    ServiceInputDefinition::with_args::<PostgresInputArgs>(create_provider)
        .name("postgres")
        .schemes(["postgres", "postgresql"])
        .build()
        .expect("the built-in Postgres definition must be valid")
}

fn create_provider<'a>(
    reference: &'a str,
    session: &'a SessionContext,
    args: &'a PostgresInputArgs,
) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
    Box::pin(async move {
        let reference =
            PostgresReference::parse(reference, args.query.as_deref(), |name| std::env::var(name))?;
        let password = find_password(&reference, |name| std::env::var_os(name));
        let table = PostgresTable::open(
            reference,
            password,
            args.enable_row_security,
            args.connection_limit.clone(),
        )
        .await?;
        reject_unsupported_types(session, &table);
        Ok(Arc::new(table) as Arc<dyn TableProvider>)
    })
}

#[cfg(test)]
mod tests {
    use clap::Command;

    use super::*;

    #[test]
    fn errors_do_not_contain_a_password_from_the_url() {
        let definition = definition();
        let matches = definition
            .augment_args(Command::new("test"))
            .get_matches_from(["test"]);
        let binding = definition.bind(&matches).unwrap();
        let session = SessionContext::new();

        for reference in [
            "postgres://reader:hunter2@db.example.com/sales/public/orders",
            "postgres://db.example.com/sales/public/orders?password=hunter2",
        ] {
            let error =
                futures::executor::block_on(binding.create_input_provider(reference, &session))
                    .unwrap_err();
            let printed = format!("{error} {error:?}");
            assert!(!printed.contains("hunter2"), "{printed}");
        }
    }
}
