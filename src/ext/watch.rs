use std::sync::mpsc::{sync_channel, Receiver};

use crate::{backend, InitError};

/// A subscription to changes in the set of MIDI input and output ports.
///
/// Available on ALSA, CoreMIDI and Windows with the `winrt` feature. Creating a
/// watcher is optional and does not open any of the ports it watches.
///
/// Subscribe **before** listing ports. Each message means that the list may
/// have changed. Read the message first, then enumerate both directions again.
/// There can be extra notifications (including during startup), and multiple
/// changes can collapse into one. Don't wait for a notification to get the
/// initial list. A disconnected channel means the watcher has stopped.
///
/// This isn't a log of individual unplug events. Even an unchanged list can't
/// prove that an existing connection is still alive: a device can disappear
/// and return with the same ID between two scans. Applications decide when to
/// close and reopen connections.
///
/// ```no_run
/// use midir::{ext::PortWatcher, MidiInput, MidiOutput};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let watcher = PortWatcher::new()?;
/// let input = MidiInput::new("Inputs")?;
/// let output = MidiOutput::new("Outputs")?;
/// loop {
///     println!("{} in, {} out", input.port_count(), output.port_count());
///     watcher.changes().recv()?;
/// }
/// # }
/// ```
#[must_use = "dropping the watcher unsubscribes from port changes"]
pub struct PortWatcher {
    changes: Receiver<()>,
    _subscription: backend::PortSubscription,
}

impl PortWatcher {
    /// Start watching both directions. Drop the watcher to unsubscribe.
    pub fn new() -> Result<Self, InitError> {
        // One pending refresh is enough. Never block a native notification
        // thread on the application, or accumulate an unbounded event queue.
        let (notify, changes) = sync_channel(1);
        let subscription = backend::PortSubscription::new(notify)?;
        Ok(Self {
            changes,
            _subscription: subscription,
        })
    }

    /// Receive invalidations with `recv`, `recv_timeout` or `try_recv`.
    pub fn changes(&self) -> &Receiver<()> {
        &self.changes
    }
}
