use std::{
    backtrace::BacktraceStatus,
    fmt::Write as _,
    io::{self, Write as _},
    process::ExitCode,
    sync::mpsc,
    thread,
    time::Duration,
};

use anyhow::Result;
use mimalloc::MiMalloc;
use silk_chiffon::{Cli, Command, Interrupted};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

fn main() -> ExitCode {
    let Err(error) = run() else {
        return ExitCode::SUCCESS;
    };
    let interrupted = error.downcast_ref::<Interrupted>().or_else(|| {
        error
            .chain()
            .find_map(|cause| cause.downcast_ref::<Interrupted>())
    });
    if let Some(&interrupted) = interrupted {
        // Give stderr a chance to drain without letting it prevent exit by signal. A backtrace can take
        // longer than that to format, and the message would be lost.
        let (reported, done) = mpsc::channel();
        let _ = thread::Builder::new().spawn(move || {
            let _ = writeln!(io::stderr().lock(), "Error: {}", report(&error));
            let _ = reported.send(());
        });
        let _ = done.recv_timeout(Duration::from_millis(250));
        interrupted.raise();
    }
    eprintln!("Error: {}{}", report(&error), backtrace(&error));
    ExitCode::FAILURE
}

fn run() -> Result<()> {
    #[cfg(unix)]
    raise_open_file_limit();

    let cli = Cli::parse();

    if let Command::Completions { shell } = &cli.command {
        Command::generate_completions(*shell);
        return Ok(());
    }

    let thread_budget = cli.command.runtime_worker_threads();

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    builder.worker_threads(thread_budget);
    let runtime = builder.build()?;

    runtime.block_on(cli.command.execute())
}

/// Formats an error as anyhow's `Debug` does, but without the backtrace, and without the causes whose
/// message is already the end of the message before them.
///
/// DataFusion's errors, the local object store's, and others write their source's message into their
/// own and still return the source, so anyhow would print it again.
fn report(error: &anyhow::Error) -> String {
    let mut report = error.to_string();
    let mut causes = Vec::new();
    let mut previous = report.clone();
    for cause in error.chain().skip(1) {
        let message = cause.to_string();
        if !previous.ends_with(&message) {
            causes.push(message.clone());
        }
        previous = message;
    }
    if let [cause] = causes.as_slice() {
        write!(
            report,
            "\n\nCaused by:\n    {}",
            cause.replace('\n', "\n    ")
        )
        .unwrap();
    } else if !causes.is_empty() {
        report.push_str("\n\nCaused by:");
        for (number, cause) in causes.iter().enumerate() {
            write!(
                report,
                "\n{number:>5}: {}",
                cause.replace('\n', "\n       ")
            )
            .unwrap();
        }
    }
    report
}

fn backtrace(error: &anyhow::Error) -> String {
    let backtrace = error.backtrace();
    if backtrace.status() == BacktraceStatus::Captured {
        format!("\n\nStack backtrace:\n{backtrace}")
    } else {
        String::new()
    }
}

/// Raises the soft limit on open files to the hard limit, leaving it as it is
/// where that fails.
///
/// The parallel sort keeps a quarter of the soft limit in spill files, up to
/// 4,096, and merges its smallest flushes early to stay under that. The usual
/// soft limit of 1,024 makes that 256, which a sort of 24 threads reaches at
/// its tenth flush, while the hard limit on most hosts is far higher.
#[cfg(unix)]
fn raise_open_file_limit() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    // what macOS takes at most when the hard limit is unlimited: OPEN_MAX
    const MACOS_MOST: u64 = 10_240;

    let limit = getrlimit(Resource::Nofile);
    let raised = |current| Rlimit {
        current,
        maximum: limit.maximum,
    };
    if limit.current != limit.maximum
        && setrlimit(Resource::Nofile, raised(limit.maximum)).is_err()
        && limit.current.is_some_and(|current| current < MACOS_MOST)
    {
        let _ = setrlimit(Resource::Nofile, raised(Some(MACOS_MOST)));
    }
}
