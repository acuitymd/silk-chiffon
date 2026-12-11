//! Lets SIGINT and SIGTERM stop a transform the way an error does, so that it removes the outputs it
//! has not finished.

use std::{
    future::pending,
    io,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicI32, Ordering},
    },
};

use datafusion::{
    error::DataFusionError, execution::SendableRecordBatchStream,
    physical_plan::stream::RecordBatchStreamAdapter,
};
use futures::StreamExt;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

/// The signal that stopped a command.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("interrupted by {name}")]
pub struct Interrupted {
    name: &'static str,
    #[cfg(unix)]
    number: libc::c_int,
}

impl Interrupted {
    #[cfg(unix)]
    fn new(name: &'static str, number: libc::c_int) -> Self {
        Self { name, number }
    }

    /// Ends the process with the signal, as the signal's default action would have. A shell stops a
    /// script only when the command it waited for died of SIGINT, and not when it exited with 130.
    #[cfg(unix)]
    pub fn raise(self) -> ! {
        // SAFETY: restoring the default action and raising the signal touch no memory of ours
        unsafe {
            libc::signal(self.number, libc::SIG_DFL);
            libc::raise(self.number);
        }
        // what a shell reports for a command that a signal ended, in case the signal did not
        std::process::exit(128 + self.number)
    }

    /// Nothing listens for signals here, so nothing makes an `Interrupted`.
    #[cfg(not(unix))]
    pub fn raise(self) -> ! {
        unreachable!("only Unix listens for signals")
    }
}

/// Listens for SIGINT and SIGTERM while a transform runs. The first one stops the transform, and a
/// second one ends the process at once.
#[derive(Clone, Default)]
pub(crate) struct Interrupt {
    signal: Arc<OnceLock<Interrupted>>,
    received: CancellationToken,
    /// Set when the transform starts writing. Until then, dropping it leaves nothing behind.
    writing: Arc<AtomicBool>,
    /// The number of the first signal, which the signal handler records before the listener runs.
    arrived: Arc<AtomicI32>,
}

pub(crate) struct Listener {
    // Aborting a task only schedules cancellation. These actions must be unregistered before
    // another transform registers its own.
    _actions: SignalActions,
    _task: AbortOnDropHandle<()>,
}

#[derive(Default)]
struct SignalActions {
    #[cfg(unix)]
    registrations: Vec<signal_hook_registry::SigId>,
}

#[cfg(unix)]
impl Drop for SignalActions {
    fn drop(&mut self) {
        for id in self.registrations.drain(..) {
            signal_hook_registry::unregister(id);
        }
    }
}

impl Interrupt {
    /// Starts listening. Dropping the handle stops it, so that a listener left from one transform
    /// cannot take the first signal to a later one for its second.
    pub(crate) fn listen() -> io::Result<(Self, Listener)> {
        let interrupt = Self::default();
        let mut actions = SignalActions::default();
        let mut signals = Signals::listen(&interrupt.arrived, &mut actions)?;
        let listener = interrupt.clone();
        let task = tokio::spawn(async move {
            let first = signals.next().await;
            listener
                .signal
                .set(first)
                .expect("only the listener sets the signal");
            listener.received.cancel();
        });
        Ok((
            interrupt,
            Listener {
                _actions: actions,
                _task: AbortOnDropHandle::new(task),
            },
        ))
    }

    /// Returns the signal if it arrives before the transform starts writing. Once it writes, only
    /// the stream from [`Self::stop`] reports a signal.
    pub(crate) async fn before_writing(&self) -> Interrupted {
        self.received.cancelled().await;
        if self.writing.load(Ordering::Relaxed) {
            pending::<()>().await;
        }
        self.signal()
    }

    /// Makes the stream fail when a signal arrives, so that the writers abort the outputs they have
    /// not finished.
    pub(crate) fn stop(&self, stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        self.writing.store(true, Ordering::Relaxed);
        let schema = stream.schema();
        let interrupt = self.clone();
        let batches = futures::stream::unfold(Some(stream), move |stream| {
            let interrupt = interrupt.clone();
            async move {
                let mut stream = stream?;
                tokio::select! {
                    biased;
                    () = interrupt.received.cancelled() => {
                        let error = DataFusionError::External(Box::new(interrupt.signal()));
                        Some((Err(error), None))
                    }
                    batch = stream.next() => batch.map(|batch| (batch, Some(stream))),
                }
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, batches))
    }

    /// Keeps the signal alongside a write or reporting error so the CLI can raise it after cleanup.
    pub(crate) fn finish(&self, result: anyhow::Result<()>) -> anyhow::Result<()> {
        let Some(interrupted) = Signals::arrived(&self.arrived) else {
            return result;
        };
        match result {
            Ok(()) => Err(interrupted.into()),
            Err(error) if error.chain().any(|cause| cause.is::<Interrupted>()) => Err(error),
            Err(error) => Err(error.context(interrupted)),
        }
    }

    fn signal(&self) -> Interrupted {
        *self
            .signal
            .get()
            .expect("the listener sets the signal before it cancels")
    }
}

#[cfg(unix)]
use unix::Signals;

#[cfg(unix)]
mod unix {
    use std::{
        future::pending,
        io, ptr,
        sync::{
            Arc,
            atomic::{AtomicI32, Ordering},
        },
    };

    use signal_hook_registry::SigId;
    use tokio::signal::unix::{Signal, SignalKind, signal};

    use super::{Interrupted, SignalActions};

    /// SIGINT and SIGTERM, except a signal that the process ignores.
    pub(super) struct Signals {
        interrupt: Option<Signal>,
        terminate: Option<Signal>,
    }

    impl Signals {
        /// Listens, and records the number of the first signal in `arrived`.
        pub(super) fn listen(
            arrived: &Arc<AtomicI32>,
            actions: &mut SignalActions,
        ) -> io::Result<Self> {
            let mut listen = |number, kind| {
                if is_ignored(number) {
                    return Ok(None);
                }
                actions
                    .registrations
                    .push(record(number, Arc::clone(arrived))?);
                signal(kind).map(Some)
            };
            let interrupt = listen(libc::SIGINT, SignalKind::interrupt())?;
            let terminate = listen(libc::SIGTERM, SignalKind::terminate())?;
            Ok(Self {
                interrupt,
                terminate,
            })
        }

        pub(super) async fn next(&mut self) -> Interrupted {
            tokio::select! {
                Some(()) = receive(&mut self.interrupt) => interrupted(libc::SIGINT),
                Some(()) = receive(&mut self.terminate) => interrupted(libc::SIGTERM),
                else => pending().await,
            }
        }

        /// The first signal that `listen` recorded in `arrived`.
        pub(super) fn arrived(arrived: &AtomicI32) -> Option<Interrupted> {
            match arrived.load(Ordering::SeqCst) {
                0 => None,
                number => Some(interrupted(number)),
            }
        }
    }

    fn interrupted(number: libc::c_int) -> Interrupted {
        let name = if number == libc::SIGINT {
            "SIGINT"
        } else {
            "SIGTERM"
        };
        Interrupted::new(name, number)
    }

    async fn receive(signal: &mut Option<Signal>) -> Option<()> {
        match signal {
            Some(signal) => signal.recv().await,
            None => pending().await,
        }
    }

    /// Records the first SIGINT or SIGTERM in `arrived`, and ends the process at the second. This
    /// runs in the signal handler, which sees every signal that the kernel delivers. tokio merges
    /// the signals that arrive before the listener runs again into one, and the listener may not
    /// run before the transform ends.
    fn record(number: libc::c_int, arrived: Arc<AtomicI32>) -> io::Result<SigId> {
        let action = move || {
            if arrived
                .compare_exchange(0, number, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                // Skip diagnostics here because a blocked stderr would prevent forced exit.
                // SAFETY: signal and raise are async-signal-safe.
                unsafe {
                    libc::signal(number, libc::SIG_DFL);
                    libc::raise(number);
                }
            }
        };
        // SAFETY: the action calls only async-signal-safe functions and does not allocate
        unsafe { signal_hook_registry::register(number, action) }
    }

    /// Whether the process ignores the signal, as a command that a shell script runs in the
    /// background ignores SIGINT. A handler would replace that.
    fn is_ignored(number: libc::c_int) -> bool {
        // SAFETY: a zeroed `sigaction` is a valid value, and with a null new action the call only
        // writes the current action into it
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            libc::sigaction(number, ptr::null(), &raw mut action) == 0
                && action.sa_sigaction == libc::SIG_IGN
        }
    }
}

#[cfg(not(unix))]
use other::Signals;

#[cfg(not(unix))]
mod other {
    use std::{
        future::pending,
        io,
        sync::{Arc, atomic::AtomicI32},
    };

    use super::{Interrupted, SignalActions};

    /// Nothing, so that a signal ends the process as it did before.
    pub(super) struct Signals;

    impl Signals {
        pub(super) fn listen(
            _arrived: &Arc<AtomicI32>,
            _actions: &mut SignalActions,
        ) -> io::Result<Self> {
            Ok(Self)
        }

        pub(super) async fn next(&mut self) -> Interrupted {
            pending().await
        }

        pub(super) fn arrived(_arrived: &AtomicI32) -> Option<Interrupted> {
            None
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::{Interrupt, Interrupted};

    #[tokio::test]
    async fn only_the_current_transform_records_a_signal_before_its_listener_runs() {
        let (previous, listener) = Interrupt::listen().unwrap();
        drop(listener);
        let (interrupt, _listener) = Interrupt::listen().unwrap();
        // the listener task cannot run on this single-threaded runtime until the test awaits, and
        // raise runs the signal handler before it returns
        // SAFETY: the handler that `listen` installed takes the signal
        unsafe { libc::raise(libc::SIGINT) };
        assert!(previous.finish(Ok(())).is_ok());
        assert!(interrupt.finish(Ok(())).is_err());

        let report_error = std::io::Error::from(std::io::ErrorKind::BrokenPipe);
        let error = interrupt.finish(Err(report_error.into())).unwrap_err();
        assert_eq!(
            error.downcast_ref::<Interrupted>().unwrap().number,
            libc::SIGINT
        );
        assert!(error.chain().any(|cause| cause.is::<std::io::Error>()));
    }
}
