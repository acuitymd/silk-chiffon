//! The password lookup, which follows libpq.

use std::{
    ffi::OsString,
    fs::File,
    io::Read,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use thiserror::Error;

use crate::reference::{Host, PostgresReference};

#[derive(Debug, Error)]
#[error("ignoring the password file {0:?}, because others can access it; run chmod 600 on it")]
struct UnsafePasswordFile(PathBuf);

/// Returns the password from `PGPASSWORD`, or from the file that `PGPASSFILE` names, or from
/// `~/.pgpass`.
///
/// A file that cannot be used is not an error, because the server may not ask for a password.
#[cfg_attr(not(test), expect(dead_code, reason = "nothing opens a session yet"))]
pub(crate) fn find_password(
    reference: &PostgresReference,
    env: impl Fn(&str) -> Option<OsString>,
) -> Option<Vec<u8>> {
    let env = |name| env(name).filter(|value| !value.is_empty());
    if let Some(password) = env("PGPASSWORD") {
        return Some(password.into_encoded_bytes());
    }
    let path = match env("PGPASSFILE") {
        Some(path) => path.into(),
        None => std::env::home_dir()?.join(".pgpass"),
    };
    match read_password_file(&path) {
        Ok(contents) => find_entry(&contents?, reference),
        Err(warning) => {
            eprintln!("warning: {warning}");
            None
        }
    }
}

/// Returns `None` for a file that does not exist or cannot be read.
fn read_password_file(path: &Path) -> Result<Option<Vec<u8>>, UnsafePasswordFile> {
    let Ok(mut file) = File::open(path) else {
        return Ok(None);
    };
    let Ok(metadata) = file.metadata() else {
        return Ok(None);
    };
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(UnsafePasswordFile(path.to_owned()));
    }
    let mut contents = Vec::new();
    Ok(file.read_to_end(&mut contents).is_ok().then_some(contents))
}

/// Returns the password from the first line that matches.
///
/// A line is `host:port:database:user:password`.
fn find_entry(contents: &[u8], reference: &PostgresReference) -> Option<Vec<u8>> {
    let host = match &reference.host {
        Host::Tcp(host) => host.as_bytes(),
        // libpq's default directory, which some distributions change
        Host::SocketDirectory(directory) if directory.as_os_str() == "/tmp" => b"localhost",
        Host::SocketDirectory(directory) => directory.as_os_str().as_encoded_bytes(),
    };
    let port = reference.port.to_string();
    let connection = [
        host,
        port.as_bytes(),
        reference.database.as_bytes(),
        reference.user.as_bytes(),
    ];
    contents
        .split(|byte| *byte == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
        .filter(|line| !line.starts_with(b"#"))
        .find_map(|line| {
            let password = connection.iter().try_fold(line, |line, value| {
                if let Some(rest) = line.strip_prefix(b"*:") {
                    return Some(rest);
                }
                let (field, rest) = split_field(line);
                rest.filter(|_| field == *value)
            })?;
            Some(split_field(password).0)
        })
}

/// Returns the first field without its escapes, and what follows its `:`.
fn split_field(line: &[u8]) -> (Vec<u8>, Option<&[u8]>) {
    let mut field = Vec::new();
    let mut bytes = line.iter();
    while let Some(byte) = bytes.next() {
        match byte {
            b':' => return (field, Some(bytes.as_slice())),
            b'\\' => field.push(*bytes.next().unwrap_or(byte)),
            _ => field.push(*byte),
        }
    }
    (field, None)
}

#[cfg(test)]
mod tests {
    use std::{env::VarError, fs::Permissions, io::Write, os::unix::fs::PermissionsExt};

    use tempfile::NamedTempFile;

    use super::*;

    fn reference(authority: &str) -> PostgresReference {
        let url = format!("postgres://{authority}/sales/public/orders");
        PostgresReference::parse(&url, None, |_| Err(VarError::NotPresent)).unwrap()
    }

    fn password_file(contents: &str) -> NamedTempFile {
        // only its owner can access it
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        file
    }

    fn find(authority: &str, contents: &str) -> Option<String> {
        let file = password_file(contents);
        let env = |name: &str| (name == "PGPASSFILE").then(|| file.path().into());
        find_password(&reference(authority), env)
            .map(|password| String::from_utf8(password).unwrap())
    }

    #[test]
    fn the_first_line_that_matches_every_field_wins() {
        let contents = "\
            # db.example.com:5432:sales:reader:comment\n\
            other.example.com:5432:sales:reader:other host\n\
            db.example.com:5432:sales:reader\n\
            db.example.com:5432:sales:reader:exact\r\n\
            *:6543:*:*:any host\n\
            db.example.com:*:*:*:late\n";

        for (authority, expected) in [
            ("reader@db.example.com", Some("exact")),
            ("writer@db.example.com", Some("late")),
            ("reader@third.example.com:6543", Some("any host")),
            ("reader@third.example.com", None),
        ] {
            assert_eq!(
                find(authority, contents).as_deref(),
                expected,
                "{authority}"
            );
        }
    }

    #[test]
    fn colons_and_backslashes_are_escaped() {
        let contents = r"2001\:db8\:\:1:5432:sales:corp\\reader:a\:b\\c:ignored";
        let password = find(r"corp%5Creader@[2001:db8::1]", contents);
        assert_eq!(password.as_deref(), Some(r"a:b\c"));
    }

    #[test]
    fn localhost_matches_the_default_socket_directory() {
        let contents = "localhost:*:*:*:local\n/run/postgres:*:*:*:socket";
        assert_eq!(find("reader@%2Ftmp", contents).as_deref(), Some("local"));
        assert_eq!(
            find("reader@%2Frun%2Fpostgres", contents).as_deref(),
            Some("socket")
        );
    }

    #[test]
    fn a_file_that_others_can_access_is_ignored_with_a_warning() {
        for mode in [0o640, 0o604] {
            let file = password_file("*:*:*:*:secret");
            file.as_file()
                .set_permissions(Permissions::from_mode(mode))
                .unwrap();

            let env = |name: &str| (name == "PGPASSFILE").then(|| file.path().into());
            assert_eq!(find_password(&reference("reader@localhost"), env), None);
            let warning = read_password_file(file.path()).unwrap_err().to_string();
            assert!(warning.contains("chmod 600"), "{warning}");
        }
    }

    #[test]
    fn a_missing_file_is_not_an_error() {
        let env = |name: &str| (name == "PGPASSFILE").then(|| "/does/not/exist".into());
        assert_eq!(find_password(&reference("reader@localhost"), env), None);
        assert!(read_password_file(Path::new("/does/not/exist")).is_ok());
    }

    #[test]
    fn the_variable_wins_over_the_file_unless_it_is_empty() {
        let file = password_file("*:*:*:*:from file");
        let find = |variable: &str| {
            find_password(&reference("reader@localhost"), |name| match name {
                "PGPASSWORD" => Some(variable.into()),
                "PGPASSFILE" => Some(file.path().into()),
                _ => None,
            })
        };
        assert_eq!(
            find("from variable").as_deref(),
            Some(&b"from variable"[..])
        );
        assert_eq!(find("").as_deref(), Some(&b"from file"[..]));
    }
}
