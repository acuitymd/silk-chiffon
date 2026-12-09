//! SIGINT and SIGTERM stop a transform that is writing, and remove the output it has not finished.
#![cfg(unix)]

use std::{
    fs,
    os::unix::process::ExitStatusExt,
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
fn start(input: &Path, output: &Path, ignore_sigint: bool) -> Child {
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
        .stderr(Stdio::piped());
    command.spawn().unwrap()
}

/// Waits until the output has a staging file, which is there from the first part written until the
/// output completes or is aborted.
fn wait_for_staging_file(directory: &Path, child: &mut Child) {
    let started = Instant::now();
    while !fs::read_dir(directory)
        .unwrap()
        .any(|entry| entry.unwrap().file_name().to_string_lossy().contains('#'))
    {
        assert!(child.try_wait().unwrap().is_none(), "the transform ended");
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "no staging file"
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
    while fs::read_to_string(&status).unwrap().lines().any(|line| {
        line.strip_prefix("ShdPnd:")
            .is_some_and(|mask| u64::from_str_radix(mask.trim(), 16).unwrap() & bit != 0)
    }) {}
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
        let mut child = start(&input, &outputs.path().join("output.arrow"), false);
        wait_for_staging_file(outputs.path(), &mut child);

        send(&child, signal);
        let (status, stderr) = finish(child);

        // ended by the signal itself, so that a shell running it stops its script
        assert_eq!(status.signal(), Some(signal.as_raw()), "{name}: {stderr}");
        assert!(
            stderr.contains(&format!("interrupted by {name}")),
            "{stderr}"
        );
        let left: Vec<_> = fs::read_dir(outputs.path()).unwrap().collect();
        assert!(left.is_empty(), "{name}: {left:?}");
    }
}

#[test]
fn an_ignored_sigint_stays_ignored() {
    let inputs = TempDir::new().unwrap();
    let input = input(&inputs);
    let outputs = TempDir::new().unwrap();
    let mut child = start(&input, &outputs.path().join("output.arrow"), true);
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

/// Only on Linux: macOS merges two signals sent back to back too, but does not show another
/// process's pending signals, so a test there cannot wait until the first is delivered.
#[cfg(target_os = "linux")]
#[test]
fn a_second_signal_ends_the_transform_at_once() {
    let inputs = TempDir::new().unwrap();
    let input = input(&inputs);
    let outputs = TempDir::new().unwrap();
    let mut child = start(&input, &outputs.path().join("output.arrow"), false);
    wait_for_staging_file(outputs.path(), &mut child);

    // the second follows as soon as the first is delivered, when tokio may not have passed the
    // first to the transform yet
    send(&child, Signal::INT);
    wait_until_delivered(&child, Signal::INT);
    send(&child, Signal::INT);
    let (status, stderr) = finish(child);

    assert_eq!(status.signal(), Some(Signal::INT.as_raw()), "{stderr}");
    assert!(stderr.contains("interrupted again by SIGINT"), "{stderr}");
}
