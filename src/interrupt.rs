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

impl Interrupt {
    /// Starts listening. Dropping the handle stops it, so that a listener left from one transform
    /// cannot take the first signal to a later one for its second.
    pub(crate) fn listen() -> io::Result<(Self, AbortOnDropHandle<()>)> {
        let interrupt = Self::default();
        let mut signals = Signals::listen(&interrupt.arrived)?;
        let listener = interrupt.clone();
        let task = tokio::spawn(async move {
            let first = signals.next().await;
            listener
                .signal
                .set(first)
                .expect("only the listener sets the signal");
            listener.received.cancel();
            // the signal handler ends the process at a second signal, for as long as `signals`
            // lives
            pending::<()>().await;
            drop(signals);
        });
        Ok((interrupt, AbortOnDropHandle::new(task)))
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

    /// Fails if a signal arrived after the stream ended. The outputs had all their rows by then, so
    /// they completed and stay, but a shell script that runs the transform still has to see that it
    /// was interrupted, or it carries on. This reads what the signal handler recorded, since the
    /// listener may not have run since the signal arrived.
    pub(crate) fn after_writing(&self) -> anyhow::Result<()> {
        Signals::arrived(&self.arrived).map_or(Ok(()), |interrupted| Err(interrupted.into()))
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

    use super::Interrupted;

    /// SIGINT and SIGTERM, except a signal that the process ignores.
    pub(super) struct Signals {
        interrupt: Option<Signal>,
        terminate: Option<Signal>,
        /// The signal handler's actions, removed on drop.
        actions: Vec<SigId>,
    }

    impl Signals {
        /// Listens, and records the number of the first signal in `arrived`.
        pub(super) fn listen(arrived: &Arc<AtomicI32>) -> io::Result<Self> {
            let mut actions = Vec::new();
            let mut listen = |number, kind| {
                if is_ignored(number) {
                    return Ok(None);
                }
                actions.push(record(number, Arc::clone(arrived))?);
                signal(kind).map(Some)
            };
            let interrupt = listen(libc::SIGINT, SignalKind::interrupt())?;
            let terminate = listen(libc::SIGTERM, SignalKind::terminate())?;
            Ok(Self {
                interrupt,
                terminate,
                actions,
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

    impl Drop for Signals {
        fn drop(&mut self) {
            for id in self.actions.drain(..) {
                signal_hook_registry::unregister(id);
            }
        }
    }

    /// Records the first SIGINT or SIGTERM in `arrived`, and ends the process at the second. This
    /// runs in the signal handler, which sees every signal that the kernel delivers. tokio merges
    /// the signals that arrive before the listener runs again into one, and the listener may not
    /// run before the transform ends.
    fn record(number: libc::c_int, arrived: Arc<AtomicI32>) -> io::Result<SigId> {
        let message: &'static [u8] = if number == libc::SIGINT {
            b"Error: interrupted again by SIGINT, so the unfinished outputs were not removed\n"
        } else {
            b"Error: interrupted again by SIGTERM, so the unfinished outputs were not removed\n"
        };
        let action = move || {
            if arrived
                .compare_exchange(0, number, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                // SAFETY: write, signal and raise are async-signal-safe, and the message is static
                unsafe {
                    libc::write(libc::STDERR_FILENO, message.as_ptr().cast(), message.len());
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

    use super::Interrupted;

    /// Nothing, so that a signal ends the process as it did before.
    pub(super) struct Signals;

    impl Signals {
        pub(super) fn listen(_arrived: &Arc<AtomicI32>) -> io::Result<Self> {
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
    use super::Interrupt;

    #[tokio::test]
    async fn a_signal_the_listener_has_not_seen_still_fails_the_transform() {
        let (interrupt, _listener) = Interrupt::listen().unwrap();
        // the listener task cannot run on this single-threaded runtime until the test awaits, and
        // raise runs the signal handler before it returns
        // SAFETY: the handler that `listen` installed takes the signal
        unsafe { libc::raise(libc::SIGINT) };
        assert!(interrupt.after_writing().is_err());
    }
}
