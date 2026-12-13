use std::{collections::BTreeMap, env::VarError, fmt, net::IpAddr, path::PathBuf, time::Duration};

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
    /// With `VerifyFull`, `None` means the authorities that the system trusts.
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

// no variant holds text from the URL, because it can contain a password
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub(crate) enum PostgresReferenceError {
    #[error("invalid Postgres URL; expected postgres://[user@]host[:port]/database/schema/table")]
    InvalidUrl,
    #[error("a Postgres URL cannot contain a password; use PGPASSWORD or a password file")]
    Password,
    #[error("a Postgres URL must be UTF-8 after percent-decoding")]
    NotUtf8,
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
        let url = Url::parse(input).map_err(|_| PostgresReferenceError::InvalidUrl)?;
        if url.password().is_some() {
            return Err(PostgresReferenceError::Password);
        }
        if url.fragment().is_some() {
            return Err(PostgresReferenceError::Fragment);
        }
        let (database, source) = parse_path(&url, query)?;
        let mut settings = parse_parameters(url.query().unwrap_or_default())?;
        if !url.username().is_empty() {
            settings.insert("user", decode(url.username())?);
        }
        if let Some(port) = url.port() {
            settings.insert("port", port.to_string());
        }
        if let Some(host) = url.host() {
            let host = match host {
                url::Host::Ipv6(address) => address.to_string(),
                host => decode(&host.to_string())?,
            };
            if settings.insert("host", host).is_some() {
                return Err(PostgresReferenceError::RepeatedParameter("host"));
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
            Some((name, port)) => parse_integer(&port)
                .and_then(|port| u16::try_from(port).ok())
                .filter(|port| *port != 0)
                .ok_or(PostgresReferenceError::InvalidSetting {
                    name,
                    expected: "a number from 1 to 65535",
                })?,
            None => DEFAULT_PORT,
        };
        let (_, user) = setting("user", "PGUSER")?.ok_or(PostgresReferenceError::MissingUser)?;
        let root_certificate = setting("sslrootcert", "PGSSLROOTCERT")?.map(|(_, path)| path);
        let system_roots = root_certificate.as_deref() == Some("system");
        let root_certificate = root_certificate
            .filter(|_| !system_roots)
            .map(PathBuf::from);
        let sslmode = match setting("sslmode", "PGSSLMODE")? {
            Some((name, mode)) => {
                let mode = TlsMode::from_sslmode(&mode).ok_or(PostgresReferenceError::InvalidSetting {
                    name,
                    expected: "verify-full, verify-ca, require, or disable; prefer and allow can fall back to an unencrypted connection",
                })?;
                // as in libpq, because the system trusts authorities that give anyone a certificate,
                // and only `verify-full` checks whose it is
                if system_roots && mode != TlsMode::VerifyFull {
                    return Err(PostgresReferenceError::InvalidSetting {
                        name,
                        expected: "verify-full with sslrootcert=system",
                    });
                }
                Some(mode)
            }
            None => system_roots.then_some(TlsMode::VerifyFull),
        };
        let mode = match (&host, sslmode) {
            // as in libpq, because Postgres does not offer TLS on Unix sockets
            (Host::SocketDirectory(_), _) => TlsMode::Disable,
            // as in libpq, so a URL that checks the certificate chain in psql checks it here too
            (Host::Tcp(_), Some(TlsMode::Require)) if root_certificate.is_some() => {
                TlsMode::VerifyCa
            }
            (Host::Tcp(_), Some(mode)) => mode,
            // libpq checks the chain whenever it has a root certificate file and uses TLS. Through a
            // tunnel on `localhost`, the certificate names another host, so this checks only the chain.
            (Host::Tcp(host), None) if is_loopback(host) && root_certificate.is_some() => {
                TlsMode::VerifyCa
            }
            (Host::Tcp(host), None) if is_loopback(host) => TlsMode::Disable,
            (Host::Tcp(_), None) => TlsMode::VerifyFull,
        };
        let connect_timeout = match settings.get("connect_timeout") {
            Some(seconds) => {
                let seconds =
                    parse_integer(seconds).ok_or(PostgresReferenceError::InvalidSetting {
                        name: "connect_timeout",
                        expected: "an integer number of seconds, where 0 or less means no limit",
                    })?;
                // as in libpq, 0 or a negative number means no limit
                (seconds > 0).then(|| Duration::from_secs(seconds.unsigned_abs().into()))
            }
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

fn parse_path(url: &Url, query: Option<&str>) -> Result<(String, Source), PostgresReferenceError> {
    let segments = url
        .path_segments()
        .ok_or(PostgresReferenceError::Path)?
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
    for parameter in parameters.split('&').filter(|text| !text.is_empty()) {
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
        if !value.is_empty() && settings.insert(name, decode(value)?).is_some() {
            return Err(PostgresReferenceError::RepeatedParameter(name));
        }
    }
    Ok(settings)
}

/// Parses an integer setting as libpq does, which allows whitespace around it.
fn parse_integer(value: &str) -> Option<i32> {
    // C's isspace, which also counts the vertical tab that Rust's ASCII whitespace leaves out
    value
        .trim_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r'])
        .parse()
        .ok()
}

fn decode(text: &str) -> Result<String, PostgresReferenceError> {
    percent_decode_str(text)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .map_err(|_| PostgresReferenceError::NotUtf8)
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
    fn names_are_percent_decoded_and_otherwise_exact() {
        let reference =
            parse("postgres://Re%40der@db.example.com/Sales%2FEU/a.B+c/%22Orders%22%20%2541")
                .unwrap();
        assert_eq!(reference.user, "Re@der");
        assert_eq!(reference.database, "Sales/EU");
        assert_eq!(reference.source, table("a.B+c", "\"Orders\" %41"));

        let not_utf8 = "postgres://db.example.com/sales/public/%FF";
        assert!(message(parse(not_utf8)).contains("UTF-8"));
    }

    #[test]
    fn an_at_sign_after_the_host_is_part_of_a_name() {
        let reference = parse("postgres://reader@host:5432/app/public/t@ble").unwrap();
        assert_eq!(reference.source, table("public", "t@ble"));

        let reference = parse("postgres://reader:12/secret@host/sales/orders").unwrap();
        assert_eq!((reference.host, reference.port), (tcp("reader"), 12));
        assert_eq!(reference.database, "secret@host");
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
            ("", "?host=db.example.com", tcp("db.example.com"), 5432),
            ("%2Fvar%2Frun%2Fpostgresql:6543", "", socket(), 6543),
        ] {
            let input = format!("postgres://{authority}/sales/public/orders{parameters}");
            let reference = parse(&input).unwrap();
            assert_eq!((reference.host, reference.port), (host, port), "{input}");
        }
    }

    #[test]
    fn a_missing_host_is_an_error() {
        assert!(message(parse("postgres:///sales/public/orders")).contains("PGHOST"));
    }

    #[test]
    fn a_missing_user_is_an_error() {
        let input = "postgres://db.example.com/sales/public/orders";
        assert!(message(parse_with_env(input, &[])).contains("PGUSER"));
    }

    #[test]
    fn unexpected_url_parts_are_errors() {
        for (suffix, expected) in [
            ("?application_name=x", "unknown parameter"),
            ("?sslmode=require&sslmode=disable", "sslmode more than once"),
            ("?host=/tmp", "host more than once"),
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
        ] {
            let error = message(parse(input));
            assert!(error.contains("PGPASSWORD"), "{input}: {error}");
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

        let env = [("PGHOST", "/tmp"), ("PGUSER", "reader")];
        let socket = parse_with_env("postgres:///sales/public/orders", &env);
        assert_eq!(socket.unwrap().host, Host::SocketDirectory("/tmp".into()));
    }

    #[test]
    fn empty_parameters_and_variables_count_as_unset() {
        let env = [("PGPORT", ""), ("PGOPTIONS", "-c geqo=off")];
        assert_eq!(
            parse_with_env(&format!("{TABLE}?host=&sslmode=&options="), &env),
            parse_with_env(TABLE, &env[1..])
        );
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
            ("127.0.0.1", "?sslrootcert=/etc/ca.pem", TlsMode::VerifyCa),
            ("db.example.com", "?sslmode=require", TlsMode::Require),
            ("db.example.com", "?sslmode=disable", TlsMode::Disable),
        ] {
            let input = format!("postgres://{authority}/sales/public/orders{parameters}");
            assert_eq!(parse(&input).unwrap().tls.mode, mode, "{input}");
        }

        for mode in ["prefer", "allow"] {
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
    fn system_root_certificates_need_verify_full() {
        let tls = |input: &str| parse(input).unwrap().tls;
        let verify_full = TlsSettings {
            mode: TlsMode::VerifyFull,
            root_certificate: None,
        };
        let local = "postgres://localhost/sales/public/orders?sslrootcert=system";
        assert_eq!(tls(local), verify_full);
        assert_eq!(tls(&format!("{local}&sslmode=verify-full")), verify_full);
        // libpq's docs use this for a file that is called system
        assert_eq!(
            tls(&local.replace("system", "./system")).root_certificate,
            Some("./system".into())
        );

        let socket = "postgres://reader@%2Ftmp/sales/public/orders?sslrootcert=system";
        assert_eq!(tls(socket).mode, TlsMode::Disable);
        for input in [local, socket] {
            for mode in ["verify-ca", "require", "disable"] {
                let error = message(parse(&format!("{input}&sslmode={mode}")));
                assert!(error.contains("sslmode must be verify-full"), "{error}");
            }
        }
    }

    #[test]
    fn sockets_never_use_tls() {
        let socket = "postgres://reader@%2Ftmp/sales/public/orders";
        for (parameters, env) in [
            ("?sslmode=verify-full", &[][..]),
            ("", &[("PGSSLMODE", "verify-full")]),
        ] {
            let reference = parse_with_env(&format!("{socket}{parameters}"), env).unwrap();
            assert_eq!(reference.tls.mode, TlsMode::Disable, "{parameters}");
        }

        let error = message(parse(&format!("{socket}?sslmode=prefer")));
        assert!(error.contains("sslmode"), "{error}");
    }

    #[test]
    fn connect_timeout_is_whole_seconds_and_has_no_limit_below_one() {
        let timeout = |value| {
            parse(&format!("{TABLE}?connect_timeout={value}"))
                .map(|reference| reference.connect_timeout)
        };
        assert_eq!(timeout("10"), Ok(Some(Duration::from_secs(10))));
        assert_eq!(timeout("0"), Ok(None));
        assert_eq!(timeout("-1"), Ok(None));
        assert!(message(timeout("1.5")).contains("connect_timeout"));
    }

    #[test]
    fn integer_settings_allow_whitespace_around_them_as_in_libpq() {
        let reference = parse_with_env(
            &format!("{TABLE}?connect_timeout=%0B10%20"),
            &[("PGUSER", "reader"), ("PGPORT", " 6543\t")],
        )
        .unwrap();
        assert_eq!(reference.port, 6543);
        assert_eq!(reference.connect_timeout, Some(Duration::from_secs(10)));
    }

    #[test]
    fn debug_output_hides_the_query() {
        let reference = parse_query("postgres://db.example.com/sales").unwrap();
        assert!(!format!("{reference:?}").contains("SELECT"));
    }
}
