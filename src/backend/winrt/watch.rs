use std::sync::{mpsc::SyncSender, Arc, Mutex};

use windows::core::{IInspectable, Result, HSTRING};
use windows::Devices::Enumeration::{DeviceInformation, DeviceInformationUpdate, DeviceWatcher};
use windows::Devices::Midi::{MidiInPort, MidiOutPort};
use windows::Foundation::TypedEventHandler;

use crate::InitError;

// Watch the same two selectors as ports_internal. Losing either direction
// disconnects the receiver instead of silently presenting a partial view.
type Sender = Arc<Mutex<Option<SyncSender<()>>>>;
type StatusHandler = TypedEventHandler<DeviceWatcher, IInspectable>;

pub(crate) struct PortSubscription {
    _input: Watch,
    _output: Watch,
}

impl PortSubscription {
    pub(crate) fn new(notify: SyncSender<()>) -> std::result::Result<Self, InitError> {
        let sender = Arc::new(Mutex::new(Some(notify)));
        let input = MidiInPort::GetDeviceSelector().map_err(|_| InitError)?;
        let output = MidiOutPort::GetDeviceSelector().map_err(|_| InitError)?;
        Ok(Self {
            _input: Watch::start(&input, sender.clone()).map_err(|_| InitError)?,
            _output: Watch::start(&output, sender).map_err(|_| InitError)?,
        })
    }
}

fn changed(sender: &Sender) {
    if let Some(notify) = sender.lock().unwrap().as_ref() {
        let _ = notify.try_send(());
    }
}

struct Watch {
    device: DeviceWatcher,
    added: i64,
    removed: i64,
    updated: i64,
    completed: i64,
    stopped: i64,
}

impl Watch {
    fn start(selector: &HSTRING, sender: Sender) -> Result<Self> {
        let device = DeviceInformation::CreateWatcherAqsFilter(selector)?;
        let add = sender.clone();
        let added = device.Added(&TypedEventHandler::<DeviceWatcher, DeviceInformation>::new(
            move |_, _| {
                changed(&add);
                Ok(())
            },
        ))?;
        let update = sender.clone();
        let on_change =
            TypedEventHandler::<DeviceWatcher, DeviceInformationUpdate>::new(move |_, _| {
                changed(&update);
                Ok(())
            });
        let removed = device.Removed(&on_change)?;
        let updated = device.Updated(&on_change)?;
        // Reconcile changes between Start and the first complete enumeration,
        // including a transition to an empty list (which sends no Added).
        let complete = sender.clone();
        let completed = device.EnumerationCompleted(&StatusHandler::new(move |_, _| {
            changed(&complete);
            Ok(())
        }))?;
        let stopped = device.Stopped(&StatusHandler::new(move |_, _| {
            sender.lock().unwrap().take();
            Ok(())
        }))?;
        device.Start()?;
        Ok(Self {
            device,
            added,
            removed,
            updated,
            completed,
            stopped,
        })
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let _ = self.device.RemoveAdded(self.added);
        let _ = self.device.RemoveRemoved(self.removed);
        let _ = self.device.RemoveUpdated(self.updated);
        let _ = self.device.RemoveEnumerationCompleted(self.completed);
        let _ = self.device.RemoveStopped(self.stopped);
        let _ = self.device.Stop();
    }
}
