//! Postgres table and query input for Silk Chiffon.
//!
//! The host composes this connector through [`definition`]. Reference parsing, connections, and
//! reads remain private to this crate.

mod args;
mod reference;

use std::sync::Arc;

use anyhow::{Result, bail};
use datafusion::{catalog::TableProvider, prelude::SessionContext};
use futures::future::BoxFuture;
use silk_chiffon_core::ServiceInputDefinition;

use args::PostgresInputArgs;
use reference::PostgresReference;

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
    _session: &'a SessionContext,
    args: &'a PostgresInputArgs,
) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
    Box::pin(async move {
        PostgresReference::parse(reference, args.query.as_deref(), |name| std::env::var(name))?;
        bail!("reading from Postgres is not implemented yet")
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
            // unescaped delimiters end the user part early, so the rest of the password reads as
            // a port, path, parameter, or fragment
            "postgres://reader:x/hunter2@db.example.com/sales/public/orders",
            "postgres://reader:x?hunter2@db.example.com/sales/public/orders",
            "postgres://reader:x#hunter2@db.example.com/sales/public/orders",
            "postgres://reader:x@hunter2@db.example.com/sales/public/orders",
            "postgres://reader:1/hunter2@db.example.com/sales/public",
            "postgres://reader:1?hunter2=x@db.example.com/sales/public/orders",
            "postgres://reader:hunter2/sales/public/orders",
            "postgres:reader:hunter2@db.example.com/sales/public/orders",
            "postgres:///reader:hunter2@db.example.com/public/orders",
            "postgres://db example/sales/public/orders?password=hunter2",
            "postgres://db.example.com/sales/public/orders?password=x&hunter2",
            "postgres://db.example.com/sales/public/orders?password=x#hunter2",
            "postgres://db.example.com/sales/public/orders?sslpassword=hunter2",
        ] {
            let error =
                futures::executor::block_on(binding.create_input_provider(reference, &session))
                    .unwrap_err();
            let printed = format!("{error} {error:?}");
            assert!(!printed.contains("hunter2"), "{printed}");
        }
    }
}
