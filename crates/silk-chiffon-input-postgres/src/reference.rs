use std::{
    collections::BTreeMap, env::VarError, fmt, net::IpAddr, num::NonZeroU16, path::PathBuf,
    time::Duration,
};

use percent_encoding::percent_decode_str;
use thiserror::Error;
use url::Url;

const DEFAULT_PORT: u16 = 5432;
const PARAMETERS: [&str; 5] = [
    "connect_timeout",
    "host",
    "options",
    "sslmode",
    "sslrootcert",
];

/// One Postgres `--from`, with environment defaults already applied.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PostgresReference {
    pub(crate) host: Host,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) database: String,
    pub(crate) tls: TlsSettings,
    /// `None` sets no limit.
    pub(crate) connect_timeout: Option<Duration>,
    /// Server settings in libpq's `options` syntax, such as `-c statement_timeout=0`.
    pub(crate) options: Option<String>,
    pub(crate) source: Source,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Host {
    /// A host name or an IP address, without the brackets a URL puts around IPv6.
    Tcp(String),
    /// The directory that holds the server's Unix socket.
    SocketDirectory(PathBuf),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TlsSettings {
    pub(crate) mode: TlsMode,
    pub(crate) root_certificate: Option<PathBuf>,
}

/// The libpq `sslmode` values, without `allow` and `prefer`, which can fall back to plaintext.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TlsMode {
    Disable,
    Require,
    VerifyCa,
    VerifyFull,
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) enum Source {
    Table { schema: String, table: String },
    Query(String),
}

// a query can contain private names and literals
impl fmt::Debug for Source {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Table { schema, table } => formatter
                .debug_struct("Table")
                .field("schema", schema)
                .field("table", table)
                .finish(),
            Self::Query(_) => formatter.write_str("Query(<redacted>)"),
        }
    }
}

// No variant holds text from the URL or the environment, because part of a password can end up
// anywhere in a malformed URL.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub(crate) enum PostgresReferenceError {
    #[error("invalid Postgres URL: {0}")]
    Syntax(#[from] url::ParseError),
    #[error("invalid Postgres URL: expected postgres://[user@]host[:port]/database/schema/table")]
    MissingAuthority,
    #[error(
        "a Postgres URL cannot contain a password; use PGPASSWORD or a password file. If this URL has no password, write each `@` after the host as %40"
    )]
    Password,
    #[error("a Postgres URL has invalid percent-encoding; write a literal `%` as %25")]
    PercentEncoding,
    #[error("a Postgres URL cannot contain a fragment; write a literal `#` as %23")]
    Fragment,
    #[error(
        "the path of a Postgres URL must be /database/schema/table, or /database with --postgres-query"
    )]
    Path,
    #[error("this Postgres URL names only a database; add /schema/table or use --postgres-query")]
    MissingTable,
    #[error("--postgres-query needs a Postgres URL that names only a database, not a table")]
    TableWithQuery,
    #[error(
        "a Postgres URL has an unknown parameter; the supported ones are connect_timeout, host, options, sslmode, and sslrootcert"
    )]
    UnknownParameter,
    #[error("a Postgres URL sets {0} more than once")]
    RepeatedParameter(&'static str),
    #[error("a Postgres URL cannot have both a host and a host parameter")]
    TwoHosts,
    #[error("no Postgres host; put one in the URL or set PGHOST")]
    MissingHost,
    #[error("no Postgres user; put one in the URL or set PGUSER")]
    MissingUser,
    #[error("{name} must be {expected}")]
    InvalidSetting {
        name: &'static str,
        expected: &'static str,
    },
}

impl PostgresReference {
    /// Parses a Postgres URL, and fills the pieces it leaves out from the variables `env` returns.
    ///
    /// `query` is the value of `--postgres-query`. It decides whether the URL must name a table or
    /// only a database.
    pub(crate) fn parse(
        input: &str,
        query: Option<&str>,
        env: impl Fn(&str) -> Result<String, VarError>,
    ) -> Result<Self, PostgresReferenceError> {
        if may_contain_password(input) {
            return Err(PostgresReferenceError::Password);
        }
        let (_, rest) = input
            .split_once("://")
            .ok_or(PostgresReferenceError::MissingAuthority)?;
        if rest.contains('#') {
            return Err(PostgresReferenceError::Fragment);
        }
        let (location, mut settings) = match rest.split_once('?') {
            Some((location, parameters)) => (location, parse_parameters(parameters)?),
            None => (rest, BTreeMap::new()),
        };
        let (authority, path) = location.split_at(location.find('/').unwrap_or(location.len()));
        let (database, source) = parse_path(path, query)?;

        let (user, host_and_port) = authority.rsplit_once('@').unwrap_or(("", authority));
        if !user.is_empty() {
            settings.insert("user", decode(user)?);
        }
        // `Url` gets only the host and port. It rejects a user without a host, which is valid here
        // when the host comes from elsewhere, and it removes path segments such as `..`.
        let url = Url::parse(&format!("postgres://{host_and_port}"))?;
        if let Some(port) = url.port() {
            settings.insert("port", port.to_string());
        }
        if settings
            .get("host")
            .is_some_and(|directory| !directory.starts_with('/'))
        {
            return Err(PostgresReferenceError::InvalidSetting {
                name: "host",
                expected: "the absolute path of a socket directory",
            });
        }
        if let Some(host) = url.host() {
            let host = match host {
                url::Host::Ipv6(address) => address.to_string(),
                host => decode(&host.to_string())?,
            };
            if settings.insert("host", host).is_some() {
                return Err(PostgresReferenceError::TwoHosts);
            }
        }

        // returns the name that set the value, so that an error can say where to fix it
        let setting = |name: &'static str, variable: &'static str| match settings.get(name) {
            Some(value) => Ok(Some((name, value.clone()))),
            None => match env(variable) {
                Ok(value) if !value.is_empty() => Ok(Some((variable, value))),
                Ok(_) | Err(VarError::NotPresent) => Ok(None),
                Err(VarError::NotUnicode(_)) => Err(PostgresReferenceError::InvalidSetting {
                    name: variable,
                    expected: "valid UTF-8",
                }),
            },
        };

        let host = match setting("host", "PGHOST")? {
            Some((_, host)) if host.starts_with('/') => Host::SocketDirectory(host.into()),
            Some((_, host)) => Host::Tcp(host),
            None => return Err(PostgresReferenceError::MissingHost),
        };
        let port = match setting("port", "PGPORT")? {
            Some((name, port)) => port
                .parse::<NonZeroU16>()
                .map_err(|_| PostgresReferenceError::InvalidSetting {
                    name,
                    expected: "a number from 1 to 65535",
                })?
                .get(),
            None => DEFAULT_PORT,
        };
        let (_, user) = setting("user", "PGUSER")?.ok_or(PostgresReferenceError::MissingUser)?;
        let root_certificate =
            setting("sslrootcert", "PGSSLROOTCERT")?.map(|(_, path)| PathBuf::from(path));
        let sslmode = setting("sslmode", "PGSSLMODE")?
            .map(|(name, mode)| {
                TlsMode::from_sslmode(&mode).ok_or(PostgresReferenceError::InvalidSetting {
                    name,
                    expected: "verify-full, verify-ca, require, or disable; prefer and allow can fall back to an unencrypted connection",
                })
            })
            .transpose()?;
        let mode = match (&host, sslmode) {
            // as in libpq, because Postgres does not offer TLS on Unix sockets
            (Host::SocketDirectory(_), _) => TlsMode::Disable,
            // as in libpq, so a URL that checks the certificate chain in psql checks it here too
            (Host::Tcp(_), Some(TlsMode::Require)) if root_certificate.is_some() => {
                TlsMode::VerifyCa
            }
            (Host::Tcp(_), Some(mode)) => mode,
            (Host::Tcp(host), None) if is_loopback(host) => TlsMode::Disable,
            (Host::Tcp(_), None) => TlsMode::VerifyFull,
        };
        let connect_timeout = match settings.get("connect_timeout") {
            Some(seconds) => seconds
                .parse()
                .map(|seconds| (seconds > 0).then(|| Duration::from_secs(seconds)))
                .map_err(|_| PostgresReferenceError::InvalidSetting {
                    name: "connect_timeout",
                    expected: "a whole number of seconds, or 0 for no limit",
                })?,
            None => None,
        };

        Ok(Self {
            host,
            port,
            user,
            database,
            tls: TlsSettings {
                mode,
                root_certificate,
            },
            connect_timeout,
            options: setting("options", "PGOPTIONS")?.map(|(_, options)| options),
            source,
        })
    }
}

impl TlsMode {
    fn from_sslmode(mode: &str) -> Option<Self> {
        match mode {
            "disable" => Some(Self::Disable),
            "require" => Some(Self::Require),
            "verify-ca" => Some(Self::VerifyCa),
            "verify-full" => Some(Self::VerifyFull),
            _ => None,
        }
    }
}

fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Whether the URL has the shape `user:password@host`, even if it also parses without a password.
///
/// `postgres://reader:12/secret@host/sales/orders` parses as a table on the host `reader`, with the
/// port 12 and the database `secret@host`. Later errors can print a database name.
fn may_contain_password(input: &str) -> bool {
    let (_, rest) = input.split_once(':').unwrap_or(("", input));
    let rest = rest.trim_start_matches('/');
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    authority
        .find(':')
        .is_some_and(|colon| rest[colon..].contains('@'))
}

fn parse_path(path: &str, query: Option<&str>) -> Result<(String, Source), PostgresReferenceError> {
    let segments = path
        .strip_prefix('/')
        .unwrap_or_default()
        .split('/')
        .map(decode)
        .collect::<Result<Vec<_>, _>>()?;
    if segments.iter().any(String::is_empty) {
        return Err(PostgresReferenceError::Path);
    }
    match (segments.as_slice(), query) {
        ([database], Some(query)) => Ok((database.clone(), Source::Query(query.to_owned()))),
        ([database, schema, table], None) => Ok((
            database.clone(),
            Source::Table {
                schema: schema.clone(),
                table: table.clone(),
            },
        )),
        ([_], None) => Err(PostgresReferenceError::MissingTable),
        ([_, _, _], Some(_)) => Err(PostgresReferenceError::TableWithQuery),
        _ => Err(PostgresReferenceError::Path),
    }
}

fn parse_parameters(
    parameters: &str,
) -> Result<BTreeMap<&'static str, String>, PostgresReferenceError> {
    let mut settings = BTreeMap::new();
    for parameter in parameters.split('&') {
        // not `Url::query_pairs`, because it decodes `+` as a space and libpq does not
        let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        let name = decode(name)?;
        if name == "password" {
            return Err(PostgresReferenceError::Password);
        }
        let name = PARAMETERS
            .into_iter()
            .find(|known| *known == name)
            .ok_or(PostgresReferenceError::UnknownParameter)?;
        if value.is_empty() {
            return Err(PostgresReferenceError::InvalidSetting {
                name,
                expected: "set to a value",
            });
        }
        if settings.insert(name, decode(value)?).is_some() {
            return Err(PostgresReferenceError::RepeatedParameter(name));
        }
    }
    Ok(settings)
}

fn decode(text: &str) -> Result<String, PostgresReferenceError> {
    let valid_escapes = text.split('%').skip(1).all(|after_percent| {
        after_percent
            .as_bytes()
            .get(..2)
            .is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    });
    if !valid_escapes {
        return Err(PostgresReferenceError::PercentEncoding);
    }
    percent_decode_str(text)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .map_err(|_| PostgresReferenceError::PercentEncoding)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: &str = "postgres://reader@db.example.com/sales/public/orders";

    fn parse_with_env(
        input: &str,
        env: &[(&str, &str)],
    ) -> Result<PostgresReference, PostgresReferenceError> {
        PostgresReference::parse(input, None, |name| {
            env.iter()
                .find(|(variable, _)| *variable == name)
                .map(|(_, value)| (*value).to_owned())
                .ok_or(VarError::NotPresent)
        })
    }

    fn parse(input: &str) -> Result<PostgresReference, PostgresReferenceError> {
        parse_with_env(input, &[("PGUSER", "reader")])
    }

    fn parse_query(input: &str) -> Result<PostgresReference, PostgresReferenceError> {
        PostgresReference::parse(input, Some("SELECT 1"), |name| match name {
            "PGUSER" => Ok("reader".to_owned()),
            _ => Err(VarError::NotPresent),
        })
    }

    fn message<T: fmt::Debug>(result: Result<T, PostgresReferenceError>) -> String {
        result.unwrap_err().to_string()
    }

    fn tcp(host: &str) -> Host {
        Host::Tcp(host.to_owned())
    }

    fn table(schema: &str, table: &str) -> Source {
        Source::Table {
            schema: schema.to_owned(),
            table: table.to_owned(),
        }
    }

    #[test]
    fn parses_every_part_of_a_table_url() {
        let reference = parse(
            "postgres://reader@db.example.com:6543/sales/public/orders?sslmode=verify-ca&sslrootcert=/etc/ca+1.pem&connect_timeout=10&options=-c%20statement_timeout%3D0",
        )
        .unwrap();

        assert_eq!(
            reference,
            PostgresReference {
                host: tcp("db.example.com"),
                port: 6543,
                user: "reader".to_owned(),
                database: "sales".to_owned(),
                tls: TlsSettings {
                    mode: TlsMode::VerifyCa,
                    root_certificate: Some("/etc/ca+1.pem".into()),
                },
                connect_timeout: Some(Duration::from_secs(10)),
                options: Some("-c statement_timeout=0".to_owned()),
                source: table("public", "orders"),
            }
        );
    }

    #[test]
    fn both_schemes_parse_the_same() {
        assert_eq!(
            parse(TABLE).unwrap(),
            parse(&TABLE.replace("postgres:", "postgresql:")).unwrap()
        );
    }

    #[test]
    fn path_names_a_table_or_a_database_for_a_query() {
        let reference = parse_query("postgres://db.example.com/sales").unwrap();
        assert_eq!(reference.database, "sales");
        assert_eq!(reference.source, Source::Query("SELECT 1".to_owned()));

        assert!(message(parse("postgres://db.example.com/sales")).contains("--postgres-query"));
        assert!(message(parse_query(TABLE)).contains("--postgres-query"));
    }

    #[test]
    fn other_path_shapes_are_errors() {
        for path in [
            "", "/", "/a/b", "/a/b/c/d", "//b/c", "/a//c", "/a/b/", "/a/",
        ] {
            let input = format!("postgres://db.example.com{path}");
            for result in [parse(&input), parse_query(&input)] {
                assert!(message(result).contains("/database/schema/table"), "{path}");
            }
        }
    }

    #[test]
    fn names_are_decoded_once_and_otherwise_exact() {
        let reference =
            parse("postgres://Re%40der@db.example.com/Sales%2FEU/a.B+c/%22Orders%22%20%2541")
                .unwrap();
        assert_eq!(reference.user, "Re@der");
        assert_eq!(reference.database, "Sales/EU");
        assert_eq!(reference.source, table("a.B+c", "\"Orders\" %41"));

        // URL normalization would remove these segments
        let reference = parse("postgres://db.example.com/sales/../%2E").unwrap();
        assert_eq!(reference.source, table("..", "."));

        for name in ["100%", "%zz", "%FF"] {
            let input = format!("postgres://db.example.com/sales/public/{name}");
            assert!(message(parse(&input)).contains("percent"), "{name}");
        }
    }

    #[test]
    fn hosts_can_be_names_addresses_or_socket_directories() {
        let socket = || Host::SocketDirectory("/var/run/postgresql".into());
        for (authority, parameters, host, port) in [
            ("db.example.com", "", tcp("db.example.com"), 5432),
            ("192.0.2.1:6543", "", tcp("192.0.2.1"), 6543),
            ("[2001:db8::1]", "", tcp("2001:db8::1"), 5432),
            ("[2001:db8::1]:6543", "", tcp("2001:db8::1"), 6543),
            ("", "?host=/var/run/postgresql", socket(), 5432),
            ("reader@", "?host=/var/run/postgresql", socket(), 5432),
            ("%2Fvar%2Frun%2Fpostgresql:6543", "", socket(), 6543),
        ] {
            let input = format!("postgres://{authority}/sales/public/orders{parameters}");
            let reference = parse(&input).unwrap();
            assert_eq!((reference.host, reference.port), (host, port), "{input}");
        }
    }

    #[test]
    fn a_url_needs_exactly_one_host() {
        assert!(message(parse("postgres:///sales/public/orders")).contains("PGHOST"));
        assert!(message(parse(&format!("{TABLE}?host=/tmp"))).contains("host"));
        assert!(
            message(parse("postgres:///sales/public/orders?host=db.example.com"))
                .contains("socket directory")
        );
    }

    #[test]
    fn a_missing_user_is_an_error() {
        for input in [
            "postgres://db.example.com/sales/public/orders",
            "postgres://@db.example.com/sales/public/orders",
        ] {
            let error = message(parse_with_env(input, &[("PGUSER", "")]));
            assert!(error.contains("URL") && error.contains("PGUSER"), "{error}");
        }
    }

    #[test]
    fn unexpected_url_parts_are_errors() {
        for (suffix, expected) in [
            ("?application_name=x", "unknown parameter"),
            ("?", "unknown parameter"),
            ("?sslmode=require&sslmode=require", "more than once"),
            ("?sslmode=require&ssl%6Dode=disable", "more than once"),
            ("?options=", "options"),
            ("#orders", "fragment"),
        ] {
            let error = message(parse(&format!("{TABLE}{suffix}")));
            assert!(error.contains(expected), "{suffix}: {error}");
        }
    }

    #[test]
    fn a_password_in_the_url_is_an_error_that_names_the_alternative() {
        for input in [
            "postgres://reader:hunter2@db.example.com/sales/public/orders",
            "postgres://db.example.com/sales/public/orders?password=hunter2",
            "postgres://db.example.com/sales/public/orders?pass%77ord=hunter2",
            // without escapes, these read as a host and port, then a path or parameter
            "postgres://reader:12/hunter2@db.example.com/sales/public",
            "postgres://reader:12?hunter2@db.example.com/sales/public/orders",
        ] {
            let error = message(parse(input));
            assert!(error.contains("PGPASSWORD"), "{input}: {error}");
            assert!(!error.contains("hunter2"), "{input}: {error}");
        }
    }

    #[test]
    fn the_environment_fills_missing_pieces() {
        let env = [
            ("PGHOST", "env.example.com"),
            ("PGPORT", "6543"),
            ("PGUSER", "env-reader"),
            ("PGSSLMODE", "verify-ca"),
            ("PGSSLROOTCERT", "/etc/env.pem"),
            ("PGOPTIONS", "-c geqo=off"),
        ];

        let reference = parse_with_env("postgres:///sales/public/orders", &env).unwrap();
        assert_eq!(reference.host, tcp("env.example.com"));
        assert_eq!(reference.port, 6543);
        assert_eq!(reference.user, "env-reader");
        assert_eq!(reference.tls.mode, TlsMode::VerifyCa);
        assert_eq!(reference.tls.root_certificate, Some("/etc/env.pem".into()));
        assert_eq!(reference.options.as_deref(), Some("-c geqo=off"));

        let url = "postgres://url-reader@url.example.com:7654/sales/public/orders?sslmode=require&sslrootcert=/etc/url.pem&options=-c%20jit%3Doff";
        assert_eq!(parse_with_env(url, &env), parse(url));
    }

    #[test]
    fn environment_values_follow_the_same_rules() {
        for (variable, value) in [
            ("PGPORT", "0"),
            ("PGPORT", "65536"),
            ("PGSSLMODE", "prefer"),
            ("PGSSLMODE", "allow"),
        ] {
            let error = message(parse_with_env(TABLE, &[(variable, value)]));
            assert!(error.contains(variable), "{variable}={value}: {error}");
        }

        // an empty variable counts as unset, as a shell or container often leaves it
        assert_eq!(
            parse_with_env(TABLE, &[("PGPORT", ""), ("PGSSLMODE", "")]),
            parse(TABLE)
        );

        let socket = parse_with_env(
            "postgres://reader@/sales/public/orders",
            &[("PGHOST", "/tmp")],
        );
        assert_eq!(socket.unwrap().host, Host::SocketDirectory("/tmp".into()));
    }

    #[test]
    fn tls_is_verified_unless_the_server_is_local() {
        for (authority, parameters, mode) in [
            ("db.example.com", "", TlsMode::VerifyFull),
            ("192.0.2.1", "", TlsMode::VerifyFull),
            ("localhost.example.com", "", TlsMode::VerifyFull),
            ("localhost", "", TlsMode::Disable),
            ("127.0.0.2", "", TlsMode::Disable),
            ("[::1]", "", TlsMode::Disable),
            ("", "?host=/tmp", TlsMode::Disable),
            ("localhost", "?sslmode=verify-full", TlsMode::VerifyFull),
            ("db.example.com", "?sslmode=require", TlsMode::Require),
            ("db.example.com", "?sslmode=disable", TlsMode::Disable),
        ] {
            let input = format!("postgres://{authority}/sales/public/orders{parameters}");
            assert_eq!(parse(&input).unwrap().tls.mode, mode, "{input}");
        }

        for mode in ["prefer", "allow", "VERIFY-FULL", ""] {
            let error = message(parse(&format!("{TABLE}?sslmode={mode}")));
            assert!(error.contains("sslmode"), "{mode}: {error}");
        }
    }

    #[test]
    fn require_verifies_the_chain_when_there_is_a_root_certificate() {
        let mode = |parameters: &str, env: &[(&str, &str)]| {
            parse_with_env(&format!("{TABLE}{parameters}"), env)
                .unwrap()
                .tls
                .mode
        };
        let certificate = ("PGSSLROOTCERT", "/etc/ca.pem");

        for (parameters, env) in [
            ("?sslmode=require&sslrootcert=/etc/ca.pem", &[][..]),
            ("?sslmode=require", &[certificate]),
            ("?sslrootcert=/etc/ca.pem", &[("PGSSLMODE", "require")]),
            ("", &[("PGSSLMODE", "require"), certificate]),
        ] {
            assert_eq!(mode(parameters, env), TlsMode::VerifyCa, "{parameters}");
        }
        // the certificate raises only `require`
        assert_eq!(mode("?sslmode=disable", &[certificate]), TlsMode::Disable);
        assert_eq!(mode("", &[certificate]), TlsMode::VerifyFull);
    }

    #[test]
    fn sockets_never_use_tls() {
        let socket = "postgres://reader@/sales/public/orders?host=/tmp";
        for (parameters, env) in [
            ("&sslmode=verify-full", &[][..]),
            ("&sslmode=require&sslrootcert=/etc/ca.pem", &[]),
            ("", &[("PGSSLMODE", "verify-full")]),
        ] {
            let reference = parse_with_env(&format!("{socket}{parameters}"), env).unwrap();
            assert_eq!(reference.tls.mode, TlsMode::Disable, "{parameters}");
        }

        let error = message(parse(&format!("{socket}&sslmode=prefer")));
        assert!(error.contains("sslmode"), "{error}");
    }

    #[test]
    fn connect_timeout_is_whole_seconds_and_zero_waits() {
        let timeout = |value| {
            parse(&format!("{TABLE}?connect_timeout={value}"))
                .map(|reference| reference.connect_timeout)
        };
        assert_eq!(timeout("10"), Ok(Some(Duration::from_secs(10))));
        assert_eq!(timeout("0"), Ok(None));
        assert!(message(timeout("1.5")).contains("connect_timeout"));
    }

    #[test]
    fn debug_output_hides_the_query() {
        let reference = parse_query("postgres://db.example.com/sales").unwrap();
        assert!(!format!("{reference:?}").contains("SELECT"));
    }
}
