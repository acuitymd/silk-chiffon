//! Connections to Postgres.

use anyhow::{Context, Result, anyhow};
use tokio::{net::lookup_host, task::JoinHandle, time::timeout};
use tokio_postgres::{Client, Config, Connection, Socket, config::SslMode, tls::MakeTlsConnect};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{
    reference::{Host, PostgresReference, TlsMode},
    tls,
};

/// A connection with an open read-only transaction.
///
/// Dropping a session closes its connection, but does not cancel a statement that is running.
pub(crate) struct Session {
    pub(crate) client: Client,
    /// Returns the reason when the server or the network closes the connection.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the COPY reader is not written yet")
    )]
    pub(crate) connection: JoinHandle<Result<(), tokio_postgres::Error>>,
    /// A cancel request needs this, because it opens its own connection.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the COPY reader is not written yet")
    )]
    pub(crate) tls: MakeRustlsConnect,
    enable_row_security: bool,
}

impl Session {
    /// Connects and begins a transaction.
    ///
    /// Unless `enable_row_security` is set, a statement that a row-level security policy would
    /// filter is an error.
    #[cfg_attr(not(test), expect(dead_code, reason = "nothing reads a source yet"))]
    pub(crate) async fn open(
        reference: &PostgresReference,
        password: Option<&[u8]>,
        enable_row_security: bool,
    ) -> Result<Self> {
        let tls = tls::connector(&reference.tls)?;
        let (client, connection) = connect(reference, password, &tls)
            .await
            .context("cannot connect to Postgres")?;
        let connection = tokio::spawn(connection);

        let session = Self {
            client,
            connection,
            tls,
            enable_row_security,
        };
        session.begin().await?;
        Ok(session)
    }

    /// Replaces the transaction with a new one, which has a new snapshot and no locks.
    pub(crate) async fn begin_again(&self) -> Result<()> {
        self.client.batch_execute("ROLLBACK").await?;
        self.begin().await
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

type TlsStream = <MakeRustlsConnect as MakeTlsConnect<Socket>>::Stream;

/// Tries each address of the host until one accepts the connection.
async fn connect(
    reference: &PostgresReference,
    password: Option<&[u8]>,
    tls: &MakeRustlsConnect,
) -> Result<(Client, Connection<Socket, TlsStream>)> {
    let mut config = Config::new();
    config
        .port(reference.port)
        .user(&reference.user)
        .dbname(&reference.database)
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
        result = match reference.connect_timeout {
            Some(limit) => match timeout(limit, attempt).await {
                Ok(connected) => connected.map_err(Into::into),
                Err(_) => Err(anyhow!("no answer within the connect_timeout of {limit:?}")),
            },
            None => attempt.await.map_err(Into::into),
        };
        if result.is_ok() {
            break;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use std::{env::VarError, time::Duration};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, UnixListener},
        time::{sleep, timeout},
    };
    use tokio_postgres::error::SqlState;

    use super::*;
    use crate::test_postgres::{PASSWORD, certificate, reference};

    async fn open(host: &str, parameters: &str) -> Result<Session> {
        let reference = reference("postgres", host, parameters, Some("SELECT 1"));
        Session::open(&reference, Some(PASSWORD), false).await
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
        // `require` with a root certificate means `verify-ca`
        for mode in ["verify-ca", "require"] {
            let parameters = format!("?sslmode={mode}&sslrootcert={trusted}");
            assert_encrypted("127.0.0.1", &parameters).await;
            let parameters = format!("?sslmode={mode}&sslrootcert={other}");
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
            let error = Session::open(&reference, Some(b"secret"), false)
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
        assert!(Session::open(&reference, None, false).await.is_err());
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
            Session::open(&reference, None, false),
        );
        let error = opened.await.expect("no limit applied").err().unwrap();
        let error = format!("{error:#}");
        assert!(error.contains("connect_timeout"), "{error}");
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn errors_do_not_contain_a_wrong_password() {
        let reference = reference("postgres", "localhost", "", Some("SELECT 1"));
        let error = Session::open(&reference, Some(b"hunter2"), false)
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
        let session = open("localhost", "").await.unwrap();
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
    async fn a_cancel_request_uses_the_tls_settings_of_the_session() {
        let parameters = format!("?sslmode=verify-full&sslrootcert={}", certificate("ca.pem"));
        let session = open("localhost", &parameters).await.unwrap();

        // the server ignores a request that arrives before the query, so repeat it
        let cancel = async {
            loop {
                let token = session.client.cancel_token();
                token.cancel_query(session.tls.clone()).await.unwrap();
                sleep(Duration::from_millis(50)).await;
            }
        };
        let error = tokio::select! {
            result = session.client.batch_execute("SELECT pg_sleep(60)") => result.unwrap_err(),
            () = cancel => unreachable!(),
        };
        assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED));
    }

    #[tokio::test]
    #[ignore = "needs the server from `just test-postgres`"]
    async fn the_connection_task_returns_why_the_server_closed_it() {
        let options = "?options=-c%20idle_in_transaction_session_timeout%3D100";
        let session = open("localhost", options).await.unwrap();

        let error = session.connection.await.unwrap().unwrap_err();
        let message = error.as_db_error().unwrap().message();
        assert!(message.contains("idle-in-transaction timeout"), "{message}");
    }
}
