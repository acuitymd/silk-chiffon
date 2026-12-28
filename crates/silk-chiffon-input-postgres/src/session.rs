//! Connections to Postgres.

use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use parking_lot::Mutex;
use postgres_rustls::MakeTlsConnector;
use thiserror::Error;
use tokio::{net::lookup_host, task::JoinHandle, time::timeout};
use tokio_postgres::{
    Client, Config, NoTls, Socket,
    config::SslMode,
    error::SqlState,
    tls::{MakeTlsConnect, TlsConnect},
};

use crate::{
    limit::CountedConnection,
    reference::{Host, PostgresReference, TlsMode},
    tls,
};

/// Makes the server check every second whether the client is still connected while it runs a statement.
/// Otherwise it notices only when it sends rows, so the query of a command that was killed could run
/// to its end.
///
/// This does nothing before Postgres 14, which added the setting, or if the administrator, the role, or
/// `options` already set a value.
const CHECK_CLIENT_SQL: &str = "
    SELECT set_config(name, '1s', false)
    FROM pg_catalog.pg_settings
    WHERE name = 'client_connection_check_interval' AND source = 'default'
";

/// How long a TCP connection can be silent before the system checks whether the server is still there, how
/// long it waits between checks, and how many it makes. The system's own default waits for two hours first.
///
/// The server's system answers the checks, so a query can still take as long as it needs.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(60);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_RETRIES: u32 = 6;
/// How long the server's system can leave what we sent unconfirmed. The checks do not run during that time.
/// Only Linux has this setting. Its default can be about 15 minutes.
const UNCONFIRMED_LIMIT: Duration = Duration::from_secs(120);

#[derive(Debug, Error)]
#[error("no answer within the connect_timeout of {0:?}")]
pub(crate) struct NoAnswer(Duration);

/// A connection with an open read-only transaction.
///
/// If a session is dropped while a statement runs, its connection stays open until the statement ends. Call
/// `cancel` to stop the statement.
pub(crate) struct Session {
    pub(crate) client: Client,
    /// Returns the reason when the server or the network closes the connection. `None` after `run`
    /// reported it.
    connection: Mutex<Option<ConnectionTask>>,
    /// A cancel request needs this, because it opens its own connection.
    tls: Option<MakeTlsConnector>,
    enable_row_security: bool,
}

impl Session {
    /// Connects and begins a transaction.
    ///
    /// Unless `enable_row_security` is set, a statement that a row-level security policy would
    /// filter is an error. `counted` is dropped when the connection closes, which can be after the
    /// session was dropped.
    pub(crate) async fn open(
        reference: &PostgresReference,
        password: Option<&[u8]>,
        enable_row_security: bool,
        counted: CountedConnection,
    ) -> Result<Self> {
        let tls = tls::connector(&reference.tls)?;
        // the connector rejects the empty host name that tokio-postgres passes for a Unix socket
        let (client, connection, server_encoding) = match &tls {
            Some(tls) => connect(reference, password, tls, counted).await,
            None => connect(reference, password, &NoTls, counted).await,
        }
        .context("cannot connect to Postgres")?;

        let session = Self {
            client,
            connection: Mutex::new(Some(connection)),
            tls,
            enable_row_security,
        };
        // Some platforms reject the setting, and a read works without it. This runs before the
        // transaction, because an error would abort that, and because `SET TRANSACTION SNAPSHOT` has to
        // be its first statement.
        let check = session.client.batch_execute(CHECK_CLIENT_SQL).await;
        let started = async {
            if server_encoding.as_deref() == Some("SQL_ASCII") {
                // Postgres would check the text against UTF-8 as it sends it, and its error does not
                // name the column; the decoder checks it too, and does
                (session.client)
                    .batch_execute("SET client_encoding = 'SQL_ASCII'")
                    .await
                    .context("cannot ask Postgres for the text as the database stores it")?;
            }
            session.begin().await
        };
        if let Err(error) = started.await {
            // a pooler such as PgBouncer answers the first statement with its reason, and then closes
            return match check {
                Err(reason) if session.client.is_closed() => {
                    Err(anyhow::Error::new(reason).context("Postgres closed the connection"))
                }
                _ => Err(error),
            };
        }
        Ok(session)
    }

    /// Replaces the transaction with a new one, which has a new snapshot and no locks.
    pub(crate) async fn begin_again(&self) -> Result<()> {
        self.client.batch_execute("ROLLBACK").await?;
        self.begin().await
    }

    /// Waits for a statement of `client`.
    ///
    /// If the connection closed, the client does not say why. This returns the reason instead.
    pub(crate) async fn run<T>(
        &self,
        statement: impl Future<Output = Result<T, tokio_postgres::Error>>,
    ) -> Result<T> {
        let mut error = match statement.await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if error.is_closed() && self.client.is_closed() {
            let connection = self.connection.lock().take();
            if let Some(connection) = connection
                && let Ok(Err(reason)) = connection.await
            {
                error = reason;
            }
        }
        // such as when the server ends the session while it waits for the client to read rows
        if let Some(reason) = cut_off(&error) {
            return Err(anyhow::Error::new(error).context(reason));
        }
        Err(error.into())
    }

    /// Asks the server to cancel the statement that this session runs, without waiting for it.
    ///
    /// The command can exit before the request is sent. `CHECK_CLIENT_SQL` makes the server stop the
    /// statement then.
    pub(crate) fn cancel(&self) {
        let token = self.client.cancel_token();
        let tls = self.tls.clone();
        tokio::spawn(async move {
            match tls {
                Some(tls) => token.cancel_query(tls).await,
                None => token.cancel_query(NoTls).await,
            }
        });
    }

    /// Closes the connection, and waits until it no longer counts.
    ///
    /// The session must not be running a statement.
    pub(crate) async fn close(self) {
        drop(self.client);
        if let Some(connection) = self.connection.into_inner() {
            // the session is no longer needed, so it does not matter how the connection ended
            let _ = connection.await;
        }
    }

    async fn begin(&self) -> Result<()> {
        let row_security = if self.enable_row_security {
            "on"
        } else {
            "off"
        };
        self.client
            .batch_execute(&format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL row_security = {row_security}"
            ))
            .await
            .context("cannot begin a Postgres transaction")
    }
}

type ConnectionTask = JoinHandle<Result<(), tokio_postgres::Error>>;

/// Says why the server sent no reason when the connection closed before the end of a message, which
/// tokio-util reports only in these words, or before the closing message of TLS, which rustls reports as
/// `UnexpectedEof`. Without that message, TLS cannot tell where Postgres stopped.
fn cut_off(error: &tokio_postgres::Error) -> Option<&'static str> {
    let error = std::error::Error::source(error)?.downcast_ref::<std::io::Error>()?;
    if error.kind() == std::io::ErrorKind::UnexpectedEof {
        Some(
            "the TLS connection closed without its closing message, so the server could not send its reason",
        )
    } else if error.to_string() == "bytes remaining on stream" {
        Some(
            "the connection closed in the middle of a message from Postgres, so the server could not send its reason",
        )
    } else {
        None
    }
}

/// Tries each address of the host until a server accepts the connection, and returns the
/// `server_encoding` that it reported.
async fn connect<T>(
    reference: &PostgresReference,
    password: Option<&[u8]>,
    tls: &T,
    counted: CountedConnection,
) -> Result<(Client, ConnectionTask, Option<String>)>
where
    T: MakeTlsConnect<Socket, Stream: Send + 'static> + Clone,
    T::TlsConnect: TlsConnect<Socket, Future: Send> + Send,
{
    let mut config = Config::new();
    config
        .port(reference.port)
        .user(&reference.user)
        .dbname(&reference.database)
        .keepalives_idle(KEEPALIVE_IDLE)
        .keepalives_interval(KEEPALIVE_INTERVAL)
        .keepalives_retries(KEEPALIVE_RETRIES)
        .tcp_user_timeout(UNCONFIRMED_LIMIT)
        .ssl_mode(match reference.tls.mode {
            TlsMode::Disable => SslMode::Disable,
            TlsMode::Require | TlsMode::VerifyCa | TlsMode::VerifyFull => SslMode::Require,
        });
    if let Some(password) = password {
        config.password(password);
    }
    if let Some(options) = &reference.options {
        config.options(options);
    }

    let configs = match &reference.host {
        Host::SocketDirectory(directory) => {
            config.host_path(directory);
            vec![config]
        }
        Host::Tcp(host) => lookup_host((host.as_str(), reference.port))
            .await?
            .map(|address| {
                let mut config = config.clone();
                config.host(host).hostaddr(address.ip());
                config
            })
            .collect(),
    };
    let mut result = Err(anyhow!("the host has no address"));
    for config in configs {
        let attempt = config.connect(tls.clone());
        // the limit in `Config` covers only opening the socket; libpq's also covers TLS and
        // authentication, and starts again for each address
        let attempt = match reference.connect_timeout {
            Some(limit) => timeout(limit, attempt)
                .await
                .map_err(|_| anyhow::Error::new(NoAnswer(limit))),
            None => Ok(attempt.await),
        };
        // like libpq, do not try another address after a server accepted the connection, because the
        // error of that address would replace the reason, such as a certificate that is not valid
        let try_next = match &attempt {
            Ok(Ok(_)) => false,
            Ok(Err(error)) => never_connected(error),
            Err(_out_of_time) => true,
        };
        result = attempt.and_then(|connected| connected.map_err(Into::into));
        if !try_next {
            break;
        }
    }
    let (client, connection) = result?;
    let server_encoding = connection.parameter("server_encoding").map(str::to_owned);
    let connection = tokio::spawn(async move {
        let result = connection.await;
        drop(counted);
        result
    });
    Ok((client, connection, server_encoding))
}

/// Returns whether an attempt failed before a server accepted the connection, which tokio-postgres
/// says only in these words.
fn never_connected(error: &tokio_postgres::Error) -> bool {
    error.to_string() == "error connecting to server"
}

/// Returns the code of an error that the server sent.
pub(crate) fn sql_state(error: &anyhow::Error) -> Option<&SqlState> {
    error.downcast_ref::<tokio_postgres::Error>()?.code()
}

#[cfg(test)]
mod tests {
    use std::{env::VarError, time::Duration};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, UnixListener},
        time::{sleep, timeout},
    };

    use super::*;
    use crate::test_postgres::{PASSWORD, certificate, reference, uncounted};

    async fn open(host: &str, parameters: &str) -> Result<Session> {
        let reference = reference("postgres", host, parameters, Some("SELECT 1"));
        Session::open(&reference, Some(PASSWORD), false, uncounted()).await
    }

    async fn assert_encrypted(host: &str, parameters: &str) {
        let session = open(host, parameters).await.unwrap();
        let sql = "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()";
        let row = session.client.query_one(sql, &[]).await.unwrap();
        assert!(row.get::<_, bool>(0), "{host} {parameters}");
    }

    async fn assert_rejected(host: &str, parameters: &str, expected: &str) {
        let error = open(host, parameters).await.err().unwrap();
        let error = format!("{error:#}");
        assert!(error.contains(expected), "{host} {parameters}: {error}");
    }

    // the server's certificate is valid for localhost and not for 127.0.0.1

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn verify_full_checks_the_name_and_the_authority() {
        let trusted = format!("?sslmode=verify-full&sslrootcert={}", certificate("ca.pem"));
        assert_encrypted("localhost", &trusted).await;
        assert_rejected("127.0.0.1", &trusted, "not valid for name").await;

        let other = certificate("other-ca.pem");
        let untrusted = format!("?sslmode=verify-full&sslrootcert={other}");
        assert_rejected("localhost", &untrusted, "UnknownIssuer").await;
        // the authorities that the system trusts
        assert_rejected(
            "localhost",
            "?sslmode=verify-full",
            "invalid peer certificate",
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn verify_ca_checks_only_the_authority() {
        let trusted = certificate("ca.pem");
        let other = certificate("other-ca.pem");
        // with a root certificate, `require` means `verify-ca`, and so does no mode on a loopback address
        for mode in ["sslmode=verify-ca&", "sslmode=require&", ""] {
            let parameters = format!("?{mode}sslrootcert={trusted}");
            assert_encrypted("127.0.0.1", &parameters).await;
            let parameters = format!("?{mode}sslrootcert={other}");
            assert_rejected("127.0.0.1", &parameters, "UnknownIssuer").await;
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn require_encrypts_without_checking_the_certificate() {
        assert_encrypted("127.0.0.1", "?sslmode=require").await;
    }

    #[tokio::test]
    #[ignore = "needs a certificate from `just test-postgres`"]
    async fn a_server_without_tls_is_an_error_and_receives_no_credentials() {
        let root = certificate("ca.pem");
        for parameters in [
            format!("sslmode=verify-full&sslrootcert={root}"),
            format!("sslmode=verify-ca&sslrootcert={root}"),
            "sslmode=require".to_owned(),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut tls_request = [0; 8];
                stream.read_exact(&mut tls_request).await.unwrap();
                stream.write_all(b"N").await.unwrap();
                stream.read(&mut [0]).await.unwrap()
            });

            let url = format!("postgres://reader@127.0.0.1:{port}/sales?{parameters}");
            let reference =
                PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                    .unwrap();
            let error = Session::open(&reference, Some(b"secret"), false, uncounted())
                .await
                .err()
                .unwrap();
            let error = format!("{error:#}");
            assert!(error.contains("does not support TLS"), "{url}: {error}");
            let bytes_after_the_refusal = server.await.unwrap();
            assert_eq!(bytes_after_the_refusal, 0, "{url}");
        }
    }

    #[tokio::test]
    async fn a_socket_directory_holds_a_socket_for_the_port_without_tls() {
        let directory = tempfile::tempdir().unwrap();
        let listener = UnixListener::bind(directory.path().join(".s.PGSQL.6543")).unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _length = stream.read_u32().await.unwrap();
            stream.read_u32().await.unwrap()
        });

        let host = directory.path().to_str().unwrap().replace('/', "%2F");
        let url = format!("postgres://reader@{host}:6543/sales?sslmode=verify-full");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();
        assert!(
            Session::open(&reference, None, false, uncounted())
                .await
                .is_err()
        );
        // the protocol version, 3.0, where a TLS request would have 80877103
        assert_eq!(server.await.unwrap(), 3 << 16);
    }

    #[tokio::test]
    async fn connect_timeout_applies_when_the_server_does_not_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("postgres://reader@127.0.0.1:{port}/sales?connect_timeout=1");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();

        let opened = timeout(
            Duration::from_secs(10),
            Session::open(&reference, None, false, uncounted()),
        );
        let error = opened.await.expect("no limit applied").err().unwrap();
        let error = format!("{error:#}");
        assert!(error.contains("connect_timeout"), "{error}");
    }

    #[tokio::test]
    async fn a_server_without_a_free_connection_is_an_error_with_its_reason() {
        // captured from Postgres 14
        const REFUSAL: &[u8] =
            b"E\0\0\0USFATAL\0VFATAL\0C53300\0Msorry, too many clients already\0\
            Fproc.c\0L359\0RInitProcess\0\0";

        // nothing listens on the other addresses of the host, which would be a different error
        let mut addresses = lookup_host(("localhost", 0)).await.unwrap();
        let listener = TcpListener::bind(addresses.next().unwrap()).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let length = stream.read_u32().await.unwrap();
            let mut startup = vec![0; length as usize - 4];
            stream.read_exact(&mut startup).await.unwrap();
            stream.write_all(REFUSAL).await.unwrap();
        });

        let url = format!("postgres://reader@localhost:{port}/sales");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();
        let error = Session::open(&reference, None, false, uncounted())
            .await
            .err()
            .unwrap();
        let error = format!("{error:#}");
        assert!(error.contains("too many clients already"), "{error}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_refused_connection_never_connected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let config = format!("host=127.0.0.1 port={port} user=reader");
        let error = tokio_postgres::connect(&config, tokio_postgres::NoTls)
            .await
            .err()
            .unwrap();
        assert!(never_connected(&error), "{error}");
    }

    // these need a `localhost` with two addresses, as on macOS, to test more than one attempt

    #[tokio::test]
    async fn a_tls_error_is_not_replaced_by_the_error_of_the_next_address() {
        let mut addresses = lookup_host(("localhost", 0)).await.unwrap();
        let listener = TcpListener::bind(addresses.next().unwrap()).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.read_exact(&mut [0; 8]).await.unwrap();
            stream.write_all(b"N").await.unwrap();
        });

        let url = format!("postgres://reader@localhost:{port}/sales?sslmode=require");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();
        let error = Session::open(&reference, None, false, uncounted())
            .await
            .err()
            .unwrap();
        let error = format!("{error:#}");
        assert!(error.contains("does not support TLS"), "{error}");
    }

    #[tokio::test]
    async fn an_address_that_refuses_the_connection_is_skipped() {
        let addresses = lookup_host(("localhost", 0)).await.unwrap();
        let listener = TcpListener::bind(addresses.last().unwrap()).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move { listener.accept().await.unwrap() });

        let url = format!("postgres://reader@localhost:{port}/sales?connect_timeout=1");
        let reference =
            PostgresReference::parse(&url, Some("SELECT 1"), |_| Err(VarError::NotPresent))
                .unwrap();
        // the server never answers, so only whether it was reached matters
        let _ = Session::open(&reference, None, false, uncounted()).await;
        timeout(Duration::from_secs(10), server)
            .await
            .expect("the last address was not tried")
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn errors_do_not_contain_a_wrong_password() {
        let reference = reference("postgres", "127.0.0.1", "", Some("SELECT 1"));
        let error = Session::open(&reference, Some(b"hunter2"), false, uncounted())
            .await
            .err()
            .unwrap();

        let printed = format!("{error}\n{error:#}\n{error:?}\n{error:#?}");
        assert!(
            printed.contains("password authentication failed"),
            "{printed}"
        );
        assert!(!printed.contains("hunter2"), "{printed}");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_transaction_is_read_only_and_has_one_snapshot() {
        let session = open("127.0.0.1", "").await.unwrap();
        for (setting, expected) in [
            ("transaction_isolation", "repeatable read"),
            ("transaction_read_only", "on"),
        ] {
            let sql = format!("SHOW {setting}");
            let row = session.client.query_one(&sql, &[]).await.unwrap();
            assert_eq!(row.get::<_, &str>(0), expected);
        }

        let sql = "CREATE TABLE written (id int)";
        let error = session.client.batch_execute(sql).await.unwrap_err();
        let message = error.as_db_error().unwrap().message();
        assert!(message.contains("read-only transaction"), "{message}");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_url_can_change_how_often_the_server_checks_the_client() {
        for (parameters, expected) in [
            ("", "1s"),
            ("?options=-c%20client_connection_check_interval%3D0", "0"),
            ("?options=-c%20client_connection_check_interval%3D7s", "7s"),
        ] {
            let session = open("127.0.0.1", parameters).await.unwrap();
            let sql = "SHOW client_connection_check_interval";
            let row = session.client.query_one(sql, &[]).await.unwrap();
            assert_eq!(row.get::<_, &str>(0), expected, "{parameters}");
        }
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn a_cancel_request_uses_the_tls_settings_of_the_session() {
        let parameters = format!("?sslmode=verify-full&sslrootcert={}", certificate("ca.pem"));
        let session = open("localhost", &parameters).await.unwrap();

        // the server ignores a request that arrives before the query, so repeat it
        let cancel = async {
            loop {
                session.cancel();
                sleep(Duration::from_millis(50)).await;
            }
        };
        let error = tokio::select! {
            result = session.client.batch_execute("SELECT pg_sleep(60)") => result.unwrap_err(),
            () = cancel => unreachable!(),
        };
        assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    }
}
