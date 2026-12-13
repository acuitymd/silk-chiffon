//! Storage location syntax that may select more than one exact object.

use glob::Pattern;

use crate::{
    Location, LocationInput, StorageError,
    location::{redact_passwords, scheme_like_prefix},
};

/// One parsed exact location or object-path glob.
///
/// Parsing validates syntax only. Backend routing, object-store access, and expansion happen in a
/// [`StorageSession`](crate::StorageSession).
#[derive(Clone, Debug)]
pub struct LocationPattern {
    pub(crate) input: PatternInput,
}

#[derive(Clone, Debug)]
pub(crate) enum PatternInput {
    Exact(LocationInput),
    Bare {
        source: String,
    },
    Url {
        source: String,
        location: Location,
        matcher: Pattern,
        literal_prefix: String,
    },
}

impl LocationPattern {
    /// Parses a location that may contain object-path glob syntax.
    ///
    /// A raw `?` is a one-character wildcard. In an explicit URL, `??` begins the query copied to
    /// each matched exact URL; percent-encoded metacharacters are literals.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when the input is empty, ambiguous, noncanonical, contains glob
    /// syntax outside the URL path, or contains an invalid glob.
    pub fn parse(input: impl AsRef<str>) -> Result<Self, StorageError> {
        let input = input.as_ref();
        if input.is_empty() {
            return Err(StorageError::EmptyLocation);
        }

        if glob_before_url_separator(input) {
            return Err(StorageError::PatternOutsideUrlPath(redact_passwords(input)));
        }

        match scheme_like_prefix(input)? {
            Some(_) => Self::parse_url(input),
            None if has_active_glob(input) => {
                validate_recursive_globs(input, input)?;
                Pattern::new(input).map_err(|source| StorageError::InvalidLocationPattern {
                    input: redact_passwords(input),
                    source,
                })?;
                Ok(Self {
                    input: PatternInput::Bare {
                        source: input.to_owned(),
                    },
                })
            }
            None => Ok(Self {
                input: PatternInput::Exact(LocationInput::parse(input)?),
            }),
        }
    }

    /// Parses an explicit URL that may contain object-path glob syntax.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] when the input is not an explicit canonical URL or its glob syntax
    /// is invalid or appears outside the path.
    pub fn parse_url(input: impl AsRef<str>) -> Result<Self, StorageError> {
        let input = input.as_ref();
        if input.is_empty() {
            return Err(StorageError::EmptyLocation);
        }
        if glob_before_url_separator(input) {
            return Err(StorageError::PatternOutsideUrlPath(redact_passwords(input)));
        }

        let scheme = scheme_like_prefix(input)?
            .ok_or_else(|| StorageError::UrlSchemeRequired(redact_passwords(input)))?;
        let normalized_scheme = scheme.to_ascii_lowercase();
        let Some(after_scheme) = input.strip_prefix(&format!("{normalized_scheme}://")) else {
            return Err(StorageError::NonCanonicalStorageUrl {
                scheme: normalized_scheme,
                input: redact_passwords(input),
            });
        };
        let path_start = after_scheme.find('/');
        let authority = path_start.map_or(after_scheme, |index| &after_scheme[..index]);
        if authority.bytes().any(|byte| matches!(byte, b'*' | b'?'))
            || ((authority.contains('[') || authority.contains(']'))
                && url::Url::parse(&format!("{scheme}://{authority}/")).is_err())
        {
            return Err(StorageError::PatternOutsideUrlPath(redact_passwords(input)));
        }

        let (before_query, query) = match input.split_once("??") {
            Some((before_query, query)) => (before_query, Some(query)),
            None => (input, None),
        };
        let path_start = scheme.len() + 3 + path_start.unwrap_or(after_scheme.len());
        let raw_path = before_query
            .get(path_start..)
            .unwrap_or("")
            .strip_prefix('/')
            .unwrap_or("");
        if raw_path.contains('#') || query.is_some_and(|query| query.contains('#')) {
            return Err(StorageError::FragmentNotSupported(redact_passwords(input)));
        }

        validate_recursive_globs(raw_path, input)?;
        let canonical = canonical_pattern_url(before_query, path_start, query);
        let location = Location::parse_url(&canonical)?;
        if !has_active_glob(raw_path) {
            return Ok(Self {
                input: PatternInput::Exact(LocationInput::Url(location)),
            });
        }

        let matcher_source = decoded_matcher(raw_path, input)?;
        let literal_prefix = decoded_literal_prefix(raw_path, input)?;
        let matcher = Pattern::new(&matcher_source).map_err(|source| {
            StorageError::InvalidLocationPattern {
                input: redact_passwords(input),
                source,
            }
        })?;
        Ok(Self {
            input: PatternInput::Url {
                source: input.to_owned(),
                location,
                matcher,
                literal_prefix,
            },
        })
    }

    #[cfg(feature = "local-bare-paths")]
    pub(crate) fn from_file_path_pattern(
        literal_base: &std::path::Path,
        pattern: &std::path::Path,
        source: &str,
    ) -> Result<Self, StorageError> {
        let pattern_source = pattern
            .to_str()
            .ok_or_else(|| StorageError::InvalidFilePath(pattern.to_path_buf()))?;
        validate_recursive_globs(pattern_source, source)?;

        let mut literal_path = literal_base.to_path_buf();
        let mut pattern_segments = pattern_source.split('/').peekable();
        while let Some(segment) = pattern_segments.next_if(|segment| !has_active_glob(segment)) {
            literal_path.push(segment);
        }
        let active_pattern = pattern_segments.collect::<Vec<_>>().join("/");
        let literal_path = lexically_normalize_absolute_path(&literal_path);

        let absolute_pattern = literal_path.join(&active_pattern);
        let url = url::Url::from_file_path(&absolute_pattern)
            .map_err(|()| StorageError::InvalidFilePath(absolute_pattern.clone()))?;
        let location = Location::parse_url(url.as_str())?;

        let literal_url = url::Url::from_file_path(&literal_path)
            .map_err(|()| StorageError::InvalidFilePath(literal_path.clone()))?;
        let literal_location = Location::parse_url(literal_url.as_str())?;
        let literal_prefix = object_store::path::Path::from_url_path(literal_location.url().path())
            .map_err(|object_path_source| StorageError::InvalidObjectPath {
                location: literal_location.url().clone(),
                source: Box::new(object_path_source),
            })?;
        let mut matcher_source = Pattern::escape(literal_prefix.as_ref());
        if !matcher_source.is_empty() && !active_pattern.is_empty() {
            matcher_source.push('/');
        }
        matcher_source.push_str(&active_pattern);
        let matcher = Pattern::new(&matcher_source).map_err(|pattern_source| {
            StorageError::InvalidLocationPattern {
                input: source.to_owned(),
                source: pattern_source,
            }
        })?;
        Ok(Self {
            input: PatternInput::Url {
                source: source.to_owned(),
                location,
                matcher,
                literal_prefix: literal_prefix.to_string(),
            },
        })
    }
}

#[cfg(feature = "local-bare-paths")]
fn lexically_normalize_absolute_path(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};

    let mut normalized = PathBuf::from("/");
    for component in path.components() {
        match component {
            Component::RootDir => {
                normalized.clear();
                normalized.push("/");
            }
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(segment) => normalized.push(segment),
            Component::Prefix(_) => unreachable!("the storage crate supports only Unix paths"),
        }
    }
    normalized
}

fn glob_before_url_separator(input: &str) -> bool {
    input
        .find("://")
        .is_some_and(|separator| has_active_glob(&input[..separator]))
}

fn has_active_glob(input: &str) -> bool {
    input.bytes().any(|byte| matches!(byte, b'*' | b'?' | b'['))
}

fn validate_recursive_globs(path: &str, input: &str) -> Result<(), StorageError> {
    if path
        .split('/')
        .any(|segment| segment.contains("**") && segment != "**")
    {
        return Err(StorageError::InvalidLocationPattern {
            input: redact_passwords(input),
            source: glob::PatternError {
                pos: path.find("**").unwrap_or_default(),
                msg: "recursive ** must occupy a complete path segment",
            },
        });
    }
    Ok(())
}

fn canonical_pattern_url(before_query: &str, path_start: usize, query: Option<&str>) -> String {
    let mut canonical =
        String::with_capacity(before_query.len() + query.map_or(0, |q| q.len() + 1));
    canonical.push_str(&before_query[..path_start]);
    for byte in before_query[path_start..].bytes() {
        match byte {
            b'*' => canonical.push_str("%2A"),
            b'?' => canonical.push_str("%3F"),
            b'[' => canonical.push_str("%5B"),
            b']' => canonical.push_str("%5D"),
            _ => canonical.push(char::from(byte)),
        }
    }
    if let Some(query) = query {
        canonical.push('?');
        canonical.push_str(query);
    }
    canonical
}

fn decoded_matcher(raw_path: &str, input: &str) -> Result<String, StorageError> {
    let mut matcher = String::with_capacity(raw_path.len());
    let bytes = raw_path.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let start = index;
            while index + 2 < bytes.len()
                && bytes[index] == b'%'
                && bytes[index + 1].is_ascii_hexdigit()
                && bytes[index + 2].is_ascii_hexdigit()
            {
                index += 3;
            }
            if start == index {
                return Err(StorageError::InvalidPercentEncoding(redact_passwords(
                    input,
                )));
            }
            let mut decoded = Vec::with_capacity((index - start) / 3);
            for &[_, high, low] in bytes[start..index].as_chunks::<3>().0 {
                decoded.push(hex_value(high) * 16 + hex_value(low));
            }
            let decoded = std::str::from_utf8(&decoded)
                .map_err(|_| StorageError::InvalidPercentEncoding(redact_passwords(input)))?;
            matcher.push_str(&Pattern::escape(decoded));
            continue;
        }

        let byte = bytes[index];
        matcher.push(char::from(byte));
        index += 1;
    }
    Ok(matcher)
}

fn decoded_literal_prefix(raw_path: &str, input: &str) -> Result<String, StorageError> {
    let prefix = raw_path
        .split('/')
        .take_while(|segment| !has_active_glob(segment))
        .collect::<Vec<_>>()
        .join("/");
    decoded_matcher(&prefix, input).map(|prefix| unescape_matcher_literals(&prefix))
}

fn unescape_matcher_literals(input: &str) -> String {
    let mut literal = String::with_capacity(input.len());
    let characters = input.chars().collect::<Vec<_>>();
    let mut index = 0;
    while index < characters.len() {
        if index + 2 < characters.len()
            && characters[index] == '['
            && characters[index + 2] == ']'
            && matches!(characters[index + 1], '*' | '?' | '[' | ']')
        {
            literal.push(characters[index + 1]);
            index += 3;
        } else {
            literal.push(characters[index]);
            index += 1;
        }
    }
    literal
}

fn hex_value(byte: u8) -> u8 {
    match byte {
        b'0'..=b'9' => byte - b'0',
        b'a'..=b'f' => byte - b'a' + 10,
        b'A'..=b'F' => byte - b'A' + 10,
        _ => unreachable!("caller validates hexadecimal digits"),
    }
}
