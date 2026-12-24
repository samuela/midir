use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Mutex, Weak};
use std::thread::Builder;

use core_foundation::runloop::CFRunLoop;
use coremidi::{Client, Notification};

use crate::InitError;

// CoreMIDI clients are process-lived (the coremidi crate deliberately does not
// dispose them). Share a single notification client, even if callers repeatedly
// create and drop watchers. Only the run loop owns the registry long term: if it
// exits the channels disconnect and a subsequent new() can start a fresh one.
type Subscribers = Mutex<Vec<(Arc<()>, SyncSender<()>)>>;
static CURRENT: Mutex<Weak<Subscribers>> = Mutex::new(Weak::new());

pub(crate) struct PortSubscription {
    subscribers: Weak<Subscribers>,
    id: Arc<()>,
}

impl PortSubscription {
    pub(crate) fn new(notify: SyncSender<()>) -> Result<Self, InitError> {
        let mut current = CURRENT.lock().unwrap();
        let subscribers = match current.upgrade() {
            Some(active) => active,
            None => {
                let active = start()?;
                *current = Arc::downgrade(&active);
                active
            }
        };
        let id = Arc::new(());
        subscribers.lock().unwrap().push((id.clone(), notify));
        Ok(Self {
            subscribers: current.clone(),
            id,
        })
    }
}

impl Drop for PortSubscription {
    fn drop(&mut self) {
        if let Some(active) = self.subscribers.upgrade() {
            active
                .lock()
                .unwrap()
                .retain(|(id, _)| !Arc::ptr_eq(id, &self.id));
        }
    }
}

fn start() -> Result<Arc<Subscribers>, InitError> {
    let (ready, started) = sync_channel(1);
    Builder::new()
        .name("midir port watcher".into())
        .spawn(move || {
            // Notifications are delivered on the creating thread's run loop.
            // Don't require the application (e.g. a CLI) to pump one.
            let active = Arc::new(Subscribers::default());
            let subscribers = Arc::downgrade(&active);
            let callback = move |event: &Notification| {
                if matches!(
                    event,
                    Notification::SetupChanged
                        | Notification::ObjectAdded(_)
                        | Notification::ObjectRemoved(_)
                        | Notification::PropertyChanged(_)
                ) {
                    if let Some(list) = subscribers.upgrade() {
                        for (_, notify) in list.lock().unwrap().iter() {
                            let _ = notify.try_send(());
                        }
                    }
                }
            };
            if let Ok(_client) = Client::new_with_notifications("midir port watcher", callback) {
                if ready.send(active.clone()).is_ok() {
                    CFRunLoop::run_current();
                }
            }
        })
        .map_err(|_| InitError)?;
    started.recv().map_err(|_| InitError)
}
