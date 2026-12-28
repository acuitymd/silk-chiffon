//! SIGINT and SIGTERM stop a transform that is writing, and remove the output it has not finished.
#![cfg(unix)]

use std::{
    fs,
    io::{ErrorKind, Write},
    os::{
        fd::OwnedFd,
        unix::{net::UnixStream, process::ExitStatusExt},
    },
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use assert_cmd::cargo;
use rustix::process::{Pid, Signal, kill_process};
use silk_chiffon_test_support::{TestBatch, TestFile};
use tempfile::TempDir;

/// More rows than a transform writes before a test signals it, and few enough to bound the disk it
/// uses if the signal does not stop it, to about 1.6 GB.
const QUERY: &str = "SELECT value FROM generate_series(1, 200000000)";

/// Starts a transform that writes `QUERY` to `output`, with SIGINT ignored if `ignore_sigint`, as a
/// shell script ignores it for a command that it runs in the background.
fn start(input: &Path, output: &Path, ignore_sigint: bool, stderr: Stdio) -> Child {
    let binary = cargo::cargo_bin!("silk-chiffon");
    let mut command = Command::new("sh");
    let trap = if ignore_sigint { "trap '' INT; " } else { "" };
    command
        .arg("-c")
        .arg(format!(r#"{trap}exec "$0" "$@""#))
        .arg(binary)
        .args(["transform", "--from"])
        .arg(input)
        .args(["--query", QUERY, "--to"])
        .arg(output)
        .env("RUST_BACKTRACE", "1")
        .stderr(stderr);
    command.spawn().unwrap()
}

/// Waits until the output has a staging file, which is there from the first part written until the
/// output completes or is aborted.
fn wait_for_staging_file(directory: &Path, child: &mut Child) {
    wait_for_output(child, || {
        fs::read_dir(directory)
            .unwrap()
            .any(|entry| entry.unwrap().file_name().to_string_lossy().contains('#'))
    });
}

fn wait_for_output(child: &mut Child, ready: impl Fn() -> bool) {
    let started = Instant::now();
    while !ready() {
        assert!(child.try_wait().unwrap().is_none(), "the transform ended");
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the expected output did not appear"
        );
        sleep(Duration::from_millis(10));
    }
}

fn send(child: &Child, signal: Signal) {
    kill_process(Pid::from_child(child), signal).unwrap();
}

/// Waits until the kernel has delivered the signal to the transform. Linux merges a second signal
/// into one of the same kind that it has not delivered yet, and shows the pending ones in /proc.
#[cfg(target_os = "linux")]
fn wait_until_delivered(child: &Child, signal: Signal) {
    let bit = 1 << (signal.as_raw() - 1);
    let status = format!("/proc/{}/status", child.id());
    let started = Instant::now();
    while fs::read_to_string(&status).unwrap().lines().any(|line| {
        line.strip_prefix("ShdPnd:")
            .is_some_and(|mask| u64::from_str_radix(mask.trim(), 16).unwrap() & bit != 0)
    }) {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the first signal is still pending"
        );
    }
}

/// Waits for the transform to end, and returns its status and what it printed to stderr.
fn finish(mut child: Child) -> (ExitStatus, String) {
    let started = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > Duration::from_secs(60) {
            child.kill().unwrap();
            panic!("the transform did not stop");
        }
        sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    (output.status, String::from_utf8(output.stderr).unwrap())
}

fn input(directory: &TempDir) -> std::path::PathBuf {
    let input = directory.path().join("input.arrow");
    TestFile::write_arrow_batch(&input, &TestBatch::simple_with(&[1], &["a"]));
    input
}

#[test]
fn a_signal_removes_the_unfinished_output() {
    let inputs = TempDir::new().unwrap();
    let input = input(&inputs);
    for (signal, name) in [(Signal::INT, "SIGINT"), (Signal::TERM, "SIGTERM")] {
        let outputs = TempDir::new().unwrap();
        let mut child = start(
            &input,
            &outputs.path().join("output.arrow"),
            false,
            Stdio::piped(),
        );
        wait_for_staging_file(outputs.path(), &mut child);

        send(&child, signal);
        let (status, stderr) = finish(child);

        // ended by the signal itself, so that a shell running it stops its script
        assert_eq!(status.signal(), Some(signal.as_raw()), "{name}: {stderr}");
        assert!(
            stderr.contains(&format!("interrupted by {name}")),
            "{stderr}"
        );
        // it can take longer to format than the time that stderr gets before the process ends
        assert!(!stderr.contains("Stack backtrace"), "{stderr}");
        let left: Vec<_> = fs::read_dir(outputs.path()).unwrap().collect();
        assert!(left.is_empty(), "{name}: {left:?}");
    }
}

#[test]
fn an_ignored_sigint_stays_ignored() {
    let inputs = TempDir::new().unwrap();
    let input = input(&inputs);
    let outputs = TempDir::new().unwrap();
    let mut child = start(
        &input,
        &outputs.path().join("output.arrow"),
        true,
        Stdio::piped(),
    );
    wait_for_staging_file(outputs.path(), &mut child);

    send(&child, Signal::INT);
    sleep(Duration::from_millis(300));
    let ended = child.try_wait().unwrap();
    assert!(ended.is_none(), "SIGINT ended the transform: {ended:?}");
    send(&child, Signal::TERM);
    let (status, stderr) = finish(child);

    assert_eq!(status.signal(), Some(Signal::TERM.as_raw()), "{stderr}");
    assert!(stderr.contains("interrupted by SIGTERM"), "{stderr}");
    let left: Vec<_> = fs::read_dir(outputs.path()).unwrap().collect();
    assert!(left.is_empty(), "{left:?}");
}

fn full_socket() -> (UnixStream, Stdio) {
    let (reader, mut writer) = UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    for bytes in [&[0; 4096][..], &[0][..]] {
        let err = loop {
            if let Err(err) = writer.write_all(bytes) {
                break err;
            }
        };
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
    }
    writer.set_nonblocking(false).unwrap();
    (reader, Stdio::from(OwnedFd::from(writer)))
}

#[test]
fn cleanup_and_signal_exit_survive_blocked_stderr() {
    let inputs = TempDir::new().unwrap();
    let input = input(&inputs);
    let outputs = TempDir::new().unwrap();
    let output = outputs.path().join("output.arrow");
    let (_reader, stderr) = full_socket();
    let mut child = start(&input, &output, false, stderr);
    wait_for_staging_file(outputs.path(), &mut child);

    send(&child, Signal::INT);
    let (status, _) = finish(child);

    assert_eq!(status.signal(), Some(Signal::INT.as_raw()));
    assert!(fs::read_dir(outputs.path()).unwrap().next().is_none());
}

// Linux exposes pending signals so we can send two SIGINTs without the kernel merging them.
#[cfg(target_os = "linux")]
#[test]
fn a_second_signal_ends_the_transform_with_blocked_output() {
    let inputs = TempDir::new().unwrap();
    let input = input(&inputs);
    let outputs = TempDir::new().unwrap();
    let output = outputs.path().join("output.arrow");
    let (_stdout_reader, stdout) = full_socket();
    let (_stderr_reader, stderr) = full_socket();
    let mut child = Command::new(cargo::cargo_bin!("silk-chiffon"))
        .args(["transform", "--list-outputs", "--from"])
        .arg(input)
        .arg("--to")
        .arg(&output)
        .stdout(stdout)
        .stderr(stderr)
        .spawn()
        .unwrap();
    // The completed file is visible before the transform tries to print its report to stdout.
    wait_for_output(&mut child, || output.exists());

    // the second follows as soon as the first is delivered, when tokio may not have passed the
    // first to the transform yet
    send(&child, Signal::INT);
    wait_until_delivered(&child, Signal::INT);
    send(&child, Signal::INT);
    let (status, _) = finish(child);
    assert_eq!(status.signal(), Some(Signal::INT.as_raw()));
}
