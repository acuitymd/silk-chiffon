//! Public contracts for service-backed command inputs.
//!
//! A connector crate contributes an immutable [`ServiceInputDefinition`] with its name, claimed
//! schemes, typed Clap command state, and provider function. The host adds that state to its
//! command and binds it once after parsing. The resulting [`ServiceInputBinding`] creates a table
//! provider from one raw exact reference and the command's shared DataFusion session.
//!
//! Provider construction may establish reusable client or snapshot state, but it must not detach
//! ongoing read tasks. Reading begins under the provider's physical
//! [`ExecutionPlan`](datafusion::physical_plan::ExecutionPlan), and each stream returned by
//! `ExecutionPlan::execute` owns its background work. Dropping that stream must promptly cancel the
//! work and close its channels. DataFusion's `SpawnedTask`, `JoinSet`, and
//! `RecordBatchReceiverStreamBuilder` provide drop-bound task ownership for custom service plans.
//!
//! Each connector keeps its command-state type through parsing and binding. The private `binding`
//! module erases the complete typed definition or binding behind a trait object, allowing
//! connectors with different command-state types to coexist without storing `Any` values or
//! downcasting state.

mod binding;

use std::{collections::HashSet, fmt, sync::Arc};

use anyhow::Result;
use clap::{ArgMatches, Args, Command, FromArgMatches};
use datafusion::{catalog::TableProvider, prelude::SessionContext};
use futures::future::BoxFuture;
use thiserror::Error;
use url::{Url, form_urlencoded};

const REDACTED: &str = "<redacted>";

/// Creates one logical input provider from a raw exact reference, the shared session, and typed
/// command state.
///
/// The returned provider owns reusable source state. Its physical execution streams own ongoing
/// reads and must stop them when those streams are dropped.
pub type ServiceInputProviderFn<T> =
    for<'a> fn(&'a str, &'a SessionContext, &'a T) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>>;

/// Immutable metadata and typed creation behavior contributed by one service input.
#[derive(Clone)]
pub struct ServiceInputDefinition {
    name: &'static str,
    schemes: Arc<[&'static str]>,
    definition: Arc<dyn binding::ErasedServiceInputDefinition>,
}

impl fmt::Debug for ServiceInputDefinition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServiceInputDefinition")
            .field("name", &self.name)
            .field("schemes", &self.schemes)
            .finish_non_exhaustive()
    }
}

impl ServiceInputDefinition {
    /// Starts a definition whose provider receives command state parsed as `T`.
    pub fn with_args<T>(provider: ServiceInputProviderFn<T>) -> ServiceInputDefinitionBuilder<T>
    where
        T: Args + FromArgMatches + Send + Sync + 'static,
    {
        ServiceInputDefinitionBuilder::new(binding::ArgsParser::for_args(), provider)
    }

    /// Starts a definition with no service-specific command state.
    pub fn without_args(provider: ServiceInputProviderFn<()>) -> ServiceInputDefinitionBuilder<()> {
        ServiceInputDefinitionBuilder::new(binding::ArgsParser::<()>::unit(), provider)
    }

    /// Returns the canonical name used in assembly diagnostics.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Returns the exact URL schemes claimed by this input definition.
    pub fn schemes(&self) -> &[&'static str] {
        &self.schemes
    }

    /// Adds this definition's typed command state to the host command.
    pub fn augment_args(&self, command: Command) -> Command {
        self.definition.augment_args(command)
    }

    /// Binds this definition's typed command state for one parsed command.
    pub fn bind(&self, matches: &ArgMatches) -> Result<ServiceInputBinding, clap::Error> {
        Ok(ServiceInputBinding {
            name: self.name,
            binding: self.definition.bind(matches)?,
        })
    }
}

/// Builds one service-input definition while preserving its concrete command-state type.
pub struct ServiceInputDefinitionBuilder<T> {
    name: Option<&'static str>,
    schemes: Vec<&'static str>,
    args: binding::ArgsParser<T>,
    provider: ServiceInputProviderFn<T>,
}

impl<T> ServiceInputDefinitionBuilder<T>
where
    T: Send + Sync + 'static,
{
    fn new(args: binding::ArgsParser<T>, provider: ServiceInputProviderFn<T>) -> Self {
        Self {
            name: None,
            schemes: Vec::new(),
            args,
            provider,
        }
    }

    /// Sets the canonical name used for identity and diagnostics.
    pub fn name(mut self, name: &'static str) -> Self {
        self.name = Some(name);
        self
    }

    /// Replaces the exact URL schemes claimed by this definition.
    pub fn schemes(mut self, schemes: impl IntoIterator<Item = &'static str>) -> Self {
        self.schemes = schemes.into_iter().collect();
        self
    }

    /// Validates and erases the complete typed definition.
    pub fn build(self) -> Result<ServiceInputDefinition, ServiceInputDefinitionBuildError> {
        let name = self
            .name
            .ok_or(ServiceInputDefinitionBuildError::MissingName)?;
        if !valid_name(name) {
            return Err(ServiceInputDefinitionBuildError::InvalidName { name });
        }
        validate_schemes(&self.schemes)?;
        Ok(ServiceInputDefinition {
            name,
            schemes: Arc::from(self.schemes),
            definition: Arc::new(binding::TypedServiceInputDefinition::new(
                self.args,
                self.provider,
            )),
        })
    }
}

/// Invalid immutable service-input definition.
#[derive(Debug, Error, Eq, PartialEq)]
pub enum ServiceInputDefinitionBuildError {
    #[error("service input definition requires a name")]
    MissingName,
    #[error("invalid service input name {name:?}")]
    InvalidName { name: &'static str },
    #[error("service input definition requires at least one scheme")]
    MissingSchemes,
    #[error("invalid service input scheme {scheme:?}")]
    InvalidScheme { scheme: &'static str },
    #[error("duplicate service input scheme {scheme:?}")]
    DuplicateScheme { scheme: &'static str },
}

/// Command-scoped service-input behavior with its typed state already bound.
pub struct ServiceInputBinding {
    name: &'static str,
    binding: Box<dyn binding::ErasedServiceInputBinding>,
}

impl ServiceInputBinding {
    /// Returns the definition name used to attribute failures.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Creates one provider from a raw exact reference in the shared session.
    pub async fn create_input_provider(
        &self,
        reference: &str,
        session: &SessionContext,
    ) -> Result<Arc<dyn TableProvider>, ServiceInputProviderError> {
        self.binding
            .create_input_provider(reference, session)
            .await
            .map_err(|source| ServiceInputProviderError {
                service: self.name,
                reference: redact_passwords(reference),
                source,
            })
    }
}

/// Failure while one bound service input creates its logical provider.
///
/// The message contains the reference with passwords redacted, then the connector's own error. The
/// connector must keep passwords out of that error.
#[derive(Debug, Error)]
#[error("service input {service:?} failed to create a provider for {reference:?}: {source}")]
pub struct ServiceInputProviderError {
    service: &'static str,
    reference: String,
    #[source]
    source: anyhow::Error,
}

/// Replaces a password in the user part or in a `password` parameter.
///
/// This edits the text instead of a parsed URL, because a reference that does not parse can still
/// contain a password, and the rest of the reference must print as it was written.
///
/// An unescaped `/`, `?`, `#`, or `@` hides where a password ends, so everything up to the last `@`
/// is replaced. `host:5432/a@b` has the same shape as `user:password@host`, so it is redacted too.
fn redact_passwords(reference: &str) -> String {
    let mut redacted = match reference.split_once('?') {
        Some((before_query, query)) => format!("{before_query}?{}", redact_parameters(query)),
        None => reference.to_owned(),
    };

    // a reference with too few or too many slashes can still contain a password
    let Some((_, after_scheme)) = redacted.split_once(':') else {
        return redacted;
    };
    let authority = after_scheme.trim_start_matches('/');
    let authority_start = redacted.len() - authority.len();
    let authority = authority.split(['/', '?', '#']).next().unwrap_or_default();
    let Some(colon) = authority.find(':') else {
        return redacted;
    };
    let password_start = authority_start + colon + 1;
    let password_end = match redacted[password_start..].rfind('@') {
        Some(at) => password_start + at,
        // the colon belongs to a port, an IPv6 address, or a path after an empty authority
        None if Url::parse(reference).is_ok_and(|url| url.has_authority()) => return redacted,
        None => redacted.len(),
    };
    redacted.replace_range(password_start..password_end, REDACTED);
    redacted
}

fn redact_parameters(query: &str) -> String {
    let mut redacted = Vec::new();
    for parameter in query.split('&') {
        let has_password = form_urlencoded::parse(parameter.as_bytes()).any(|(name, value)| {
            format!("{name}={value}")
                .to_ascii_lowercase()
                .contains("password=")
        });
        if has_password {
            redacted.push(match parameter.split_once('=') {
                Some((name, _)) => format!("{name}={REDACTED}"),
                None => REDACTED.to_owned(),
            });
            // an unescaped `&` can be part of the password, so nothing after it is safe to print
            break;
        }
        redacted.push(parameter.to_owned());
    }
    redacted.join("&")
}

fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some('a'..='z'))
        && chars.all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        })
}

fn validate_schemes(schemes: &[&'static str]) -> Result<(), ServiceInputDefinitionBuildError> {
    if schemes.is_empty() {
        return Err(ServiceInputDefinitionBuildError::MissingSchemes);
    }
    let mut seen = HashSet::new();
    for &scheme in schemes {
        if !valid_scheme(scheme) {
            return Err(ServiceInputDefinitionBuildError::InvalidScheme { scheme });
        }
        if !seen.insert(scheme) {
            return Err(ServiceInputDefinitionBuildError::DuplicateScheme { scheme });
        }
    }
    Ok(())
}

fn valid_scheme(scheme: &str) -> bool {
    let mut chars = scheme.chars();
    matches!(chars.next(), Some('a'..='z'))
        && chars.all(|character| {
            character.is_ascii_lowercase()
                || character.is_ascii_digit()
                || matches!(character, '+' | '-' | '.')
        })
}
