//! Canonical URL syntax and backend-neutral raw location input.
//!
//! [`LocationInput`] separates explicit URL syntax from schemeless text. Parsing does not consult a
//! [`StorageRegistry`](crate::StorageRegistry), choose a backend, or assign filesystem meaning to a
//! bare string. A [`Location`] contains only a canonical URL.

use std::path::PathBuf;

use url::Url;

use crate::StorageError;

/// One parsed storage location with a canonical URL representation.
///
/// A location contains syntax only. Parsing does not require a registered backend and does not
/// contact the target store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Location {
    url: Url,
}

/// Raw location syntax before schemeless input has been assigned to a backend.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocationInput {
    /// A canonical URL with an explicit scheme.
    Url(Location),
    /// Input without a URL scheme, preserved exactly for the backend that claims it.
    Bare(String),
}

impl LocationInput {
    /// Classifies raw input without assigning meaning to schemeless text.
    ///
    /// Explicit URLs are parsed and checked for canonical spelling. Input with no scheme-like
    /// prefix is preserved exactly in [`Self::Bare`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when the input is empty or explicit URL syntax is malformed,
    /// ambiguous, or noncanonical.
    pub fn parse(input: impl AsRef<str>) -> Result<Self, StorageError> {
        let input = input.as_ref();
        if input.is_empty() {
            return Err(StorageError::EmptyLocation);
        }

        match scheme_like_prefix(input)? {
            Some(_) => Location::parse_url(input).map(Self::Url),
            None => Ok(Self::Bare(input.to_owned())),
        }
    }
}

impl From<Location> for LocationInput {
    fn from(location: Location) -> Self {
        Self::Url(location)
    }
}

impl Location {
    /// Parses a canonical storage URL with an explicit scheme.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when the input is empty, lacks a scheme, or is malformed,
    /// ambiguous, or noncanonical.
    pub fn parse_url(input: impl AsRef<str>) -> Result<Self, StorageError> {
        let input = input.as_ref();
        if input.is_empty() {
            return Err(StorageError::EmptyLocation);
        }

        let url = if let Some(raw_path) = input.strip_prefix("file:///") {
            if raw_path.starts_with('/') {
                return Err(StorageError::NonCanonicalFileUrl(redact_passwords(input)));
            }
            parse_file_url(input, raw_path)?
        } else {
            match scheme_like_prefix(input)? {
                Some(scheme) if scheme.eq_ignore_ascii_case("file") => {
                    return Err(StorageError::NonCanonicalFileUrl(redact_passwords(input)));
                }
                Some(scheme) => parse_storage_url(input, scheme)?,
                None => return Err(StorageError::UrlSchemeRequired(redact_passwords(input))),
            }
        };

        Ok(Self { url })
    }

    #[cfg(feature = "local-bare-paths")]
    pub(crate) fn from_file_path(path: impl AsRef<std::path::Path>) -> Result<Self, StorageError> {
        let path = path.as_ref();
        let url = Url::from_file_path(path)
            .map_err(|()| StorageError::InvalidFilePath(path.to_path_buf()))?;
        Ok(Self { url })
    }

    /// Returns the canonical URL, including any query supplied in URL source text.
    pub fn url(&self) -> &Url {
        &self.url
    }
}

/// Returns a location as it was written, with any password replaced.
///
/// Use this to print a location that was not parsed successfully. It can be a database URL, which belongs
/// to no storage backend and can have a password. The password is where the URL standard puts one, in
/// the user part that an `@` ends, or where libpq also takes one: in a `password` parameter, and for
/// `postgres` and `postgresql`, in a user part that the first `@` ends if no `/` comes before it, so that
/// the password can contain `?` or `#`. Without an `@`, as in `postgres://reader:secret`, both read
/// `secret` as a port, so this prints it.
pub fn redact_passwords(location: &str) -> String {
    const REDACTED: &str = "REDACTED";
    let (start, rest) = match location.split_once("://") {
        Some((scheme, rest)) => {
            let special = ["ftp", "file", "http", "https", "ws", "wss"]
                .contains(&scheme.to_ascii_lowercase().as_str());
            let host_end = |rest: &str| {
                rest.find(|c| matches!(c, '/' | '?' | '#') || (special && c == '\\'))
                    .unwrap_or(rest.len())
            };
            // the last `@` of the authority ends the user part, and its first `:` starts the password
            let mut user_end = rest[..host_end(rest)].rfind('@');
            if matches!(scheme, "postgres" | "postgresql") {
                let libpq_end = rest
                    .find(|c| matches!(c, '@' | '/'))
                    .filter(|&end| rest[end..].starts_with('@'));
                user_end = user_end.max(libpq_end);
            }
            let rest = match user_end.and_then(|end| Some((rest[..end].find(':')?, end))) {
                Some((colon, end)) => format!("{}:{REDACTED}{}", &rest[..colon], &rest[end..]),
                None => rest.to_owned(),
            };
            let (authority, rest) = rest.split_at(host_end(&rest));
            (format!("{scheme}://{authority}"), rest.to_owned())
        }
        None => (String::new(), location.to_owned()),
    };
    let (rest, fragment) = rest.split_at(rest.find('#').unwrap_or(rest.len()));
    let rest = match rest.split_once('?') {
        Some((path, query))
            if url::form_urlencoded::parse(query.as_bytes())
                .any(|(name, _)| name.eq_ignore_ascii_case("password")) =>
        {
            path
        }
        _ => rest,
    };
    format!("{start}{rest}{fragment}")
}

fn parse_storage_url(input: &str, scheme: &str) -> Result<Url, StorageError> {
    let normalized_scheme = scheme.to_ascii_lowercase();
    if scheme != normalized_scheme || !input.starts_with(&format!("{scheme}://")) {
        return Err(StorageError::NonCanonicalStorageUrl {
            scheme: normalized_scheme,
            input: redact_passwords(input),
        });
    }
    if !has_valid_percent_encoding(input) {
        return Err(StorageError::InvalidPercentEncoding(redact_passwords(
            input,
        )));
    }
    if input.contains('#') {
        return Err(StorageError::FragmentNotSupported(redact_passwords(input)));
    }

    let remainder = &input[scheme.len() + 3..];
    let authority_and_path = remainder
        .split_once('?')
        .map_or(remainder, |(before_query, _)| before_query);
    let authority = authority_and_path
        .split_once('/')
        .map_or(authority_and_path, |(authority, _)| authority);
    if authority.contains('@') {
        return Err(StorageError::UserInfoNotSupported(redact_passwords(input)));
    }
    let raw_path = authority_and_path
        .split_once('/')
        .map_or("", |(_, raw_path)| raw_path);

    let url = Url::parse(input).map_err(|source| StorageError::InvalidUrl {
        input: redact_passwords(input),
        source,
    })?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(StorageError::UserInfoNotSupported(redact_passwords(input)));
    }
    validate_canonical_url_path(input, raw_path, &url)?;
    if url.as_str() != input {
        return Err(StorageError::NonCanonicalStorageUrl {
            scheme: normalized_scheme,
            input: redact_passwords(input),
        });
    }
    Ok(url)
}

pub(crate) fn scheme_like_prefix(input: &str) -> Result<Option<&str>, StorageError> {
    let Some(colon) = input.find(':') else {
        return Ok(None);
    };
    let first_separator = input.find(['/', '\\']).unwrap_or(usize::MAX);
    if colon > first_separator {
        return Ok(None);
    }

    let scheme = &input[..colon];
    let mut characters = scheme.chars();
    let is_scheme = characters
        .next()
        .is_some_and(|character| character.is_ascii_alphabetic())
        && characters.all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.')
        });

    if !is_scheme {
        return Err(StorageError::AmbiguousLocation(redact_passwords(input)));
    }
    Ok(Some(scheme))
}

fn parse_file_url(input: &str, raw_path: &str) -> Result<Url, StorageError> {
    if !has_valid_percent_encoding(input) {
        return Err(StorageError::InvalidPercentEncoding(redact_passwords(
            input,
        )));
    }
    if raw_path.contains('#') {
        return Err(StorageError::FragmentNotSupported(redact_passwords(input)));
    }
    let raw_path = raw_path
        .split_once('?')
        .map_or(raw_path, |(before_query, _)| before_query);

    let url = Url::parse(input).map_err(|source| StorageError::InvalidUrl {
        input: redact_passwords(input),
        source,
    })?;
    validate_canonical_url_path(input, raw_path, &url)?;
    if url.as_str() != input {
        return Err(StorageError::NonCanonicalFileUrl(redact_passwords(input)));
    }
    url.to_file_path()
        .map_err(|()| StorageError::InvalidFilePath(PathBuf::from(input)))?;

    Ok(url)
}

fn validate_canonical_url_path(input: &str, raw_path: &str, url: &Url) -> Result<(), StorageError> {
    if url.path().strip_prefix('/').unwrap_or(url.path()) != raw_path {
        return Err(StorageError::NonCanonicalUrlPath(redact_passwords(input)));
    }
    Ok(())
}

fn has_valid_percent_encoding(input: &str) -> bool {
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'%' {
            index += 1;
            continue;
        }
        if index + 2 >= bytes.len()
            || !bytes[index + 1].is_ascii_hexdigit()
            || !bytes[index + 2].is_ascii_hexdigit()
        {
            return false;
        }
        index += 3;
    }
    true
}
