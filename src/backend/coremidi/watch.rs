use std::collections::HashMap;
use std::hash::Hash;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, Weak};
use std::thread::Builder;

use core_foundation::runloop::CFRunLoop;
use coremidi::{
    AnyObject, Client, Destination, Destinations, Notification, Object, Source, Sources,
};

use crate::ext::{Notifier, PortChange, PortDirection};
use crate::InitError;

// CoreMIDI clients are process-lived (the coremidi crate deliberately does not
// dispose them). Share a single notification client, even if callers repeatedly
// create and drop watchers. Only the run loop owns the registry long term: if it
// exits the subscriptions stop and a subsequent new() can start a fresh one.
#[derive(Default)]
struct Registry {
    subscribers: Mutex<Vec<(Arc<()>, Notifier)>>,
    endpoints: Mutex<Endpoints>,
}

static CURRENT: Mutex<Weak<Registry>> = Mutex::new(Weak::new());

pub(crate) struct PortSubscription {
    registry: Weak<Registry>,
    id: Arc<()>,
}

impl PortSubscription {
    pub(crate) fn new(notify: Notifier) -> Result<Self, InitError> {
        let mut current = CURRENT.lock().unwrap();
        let active = match current.upgrade() {
            Some(active) => active,
            None => {
                let active = start()?;
                *current = Arc::downgrade(&active);
                active
            }
        };
        let id = Arc::new(());
        active
            .subscribers
            .lock()
            .unwrap()
            .push((id.clone(), notify));
        Ok(Self {
            registry: current.clone(),
            id,
        })
    }
}

impl Drop for PortSubscription {
    fn drop(&mut self) {
        if let Some(active) = self.registry.upgrade() {
            active
                .subscribers
                .lock()
                .unwrap()
                .retain(|(id, _)| !Arc::ptr_eq(id, &self.id));
        }
    }
}

fn start() -> Result<Arc<Registry>, InitError> {
    let (ready, started) = sync_channel(1);
    Builder::new()
        .name("midir port watcher".into())
        .spawn(move || {
            // Notifications are delivered on the creating thread's run loop.
            // Don't require the application (e.g. a CLI) to pump one.
            let active = Arc::new(Registry::default());
            let registry = Arc::downgrade(&active);
            let callback = move |event: &Notification| {
                if let Some(active) = registry.upgrade() {
                    let change = active.endpoints.lock().unwrap().change(event);
                    if let Some(change) = change {
                        for (_, notify) in active.subscribers.lock().unwrap().iter() {
                            notify.send(change.clone());
                        }
                    }
                }
            };
            if let Ok(_client) = Client::new_with_notifications("midir port watcher", callback) {
                // Seed after installing the callback but before pumping the run loop.
                active.endpoints.lock().unwrap().refresh();
                if ready.send(active.clone()).is_ok() {
                    CFRunLoop::run_current();
                }
            }
        })
        .map_err(|_| InitError)?;
    started.recv().map_err(|_| InitError)
}

#[derive(Default)]
struct Endpoints {
    sources: EndpointIds<Source>,
    destinations: EndpointIds<Destination>,
}

impl Endpoints {
    fn refresh(&mut self) {
        self.sources.refresh(Sources, endpoint_id);
        self.destinations.refresh(Destinations, endpoint_id);
    }

    fn change(&mut self, notification: &Notification) -> Option<PortChange> {
        let (event, object) = match notification {
            Notification::SetupChanged => {
                self.refresh();
                return Some(PortChange::Rescan);
            }
            Notification::ObjectAdded(info) => (EndpointEvent::Added, &info.child),
            Notification::ObjectRemoved(info) => (EndpointEvent::Removed, &info.child),
            Notification::PropertyChanged(info) => (EndpointEvent::Changed, &info.object),
            _ => return None,
        };
        Some(match object {
            AnyObject::Source(source) => {
                self.sources
                    .change(source, PortDirection::Input, event, endpoint_id)
            }
            AnyObject::Destination(destination) => {
                self.destinations
                    .change(destination, PortDirection::Output, event, endpoint_id)
            }
            // Device or entity properties can affect endpoint display names. External
            // objects describe the setup, not ports returned by Sources/Destinations.
            _ => PortChange::Rescan,
        })
    }
}

enum EndpointEvent {
    Added,
    Removed,
    Changed,
}

struct CachedId {
    id: u32,
    missing: bool,
}

// Source and Destination are non-owning, hashable wrappers around endpoint refs.
struct EndpointIds<E>(HashMap<E, CachedId>);

impl<E> Default for EndpointIds<E> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<E: Eq + Hash> EndpointIds<E> {
    fn refresh(
        &mut self,
        endpoints: impl IntoIterator<Item = E>,
        id_of: impl Fn(&E) -> Option<u32>,
    ) {
        // Keep endpoints missing from this snapshot through one setup change, in
        // case the matching removal arrives after the setup notification.
        self.0.retain(|_, cached| !cached.missing);
        for cached in self.0.values_mut() {
            cached.missing = true;
        }
        for endpoint in endpoints {
            let id = id_of(&endpoint);
            self.update(endpoint, id);
        }
    }

    fn update(&mut self, endpoint: E, id: Option<u32>) {
        if let Some(id) = id {
            self.0.insert(endpoint, CachedId { id, missing: false });
        } else {
            self.0.remove(&endpoint);
        }
    }

    fn change(
        &mut self,
        endpoint: &E,
        direction: PortDirection,
        event: EndpointEvent,
        id_of: impl FnOnce(&E) -> Option<u32>,
    ) -> PortChange
    where
        E: Clone,
    {
        let id = match event {
            // CoreMIDI may have already disposed this endpoint. Never query it.
            EndpointEvent::Removed => match self.0.remove(endpoint) {
                Some(cached) => cached.id,
                // We know an attachment was removed but cannot identify which one.
                None => return PortChange::Overflow,
            },
            EndpointEvent::Added | EndpointEvent::Changed => {
                let id = id_of(endpoint);
                self.update(endpoint.clone(), id);
                match id {
                    Some(id) => id,
                    None => return PortChange::Rescan,
                }
            }
        }
        .to_string();
        let direction = Some(direction);
        match event {
            EndpointEvent::Added => PortChange::Added { id, direction },
            EndpointEvent::Removed => PortChange::Removed { id, direction },
            EndpointEvent::Changed => PortChange::Changed { id, direction },
        }
    }
}

fn endpoint_id(endpoint: &impl AsRef<Object>) -> Option<u32> {
    // Use the same unsigned CoreMIDI unique ID as Midi{Input,Output}Port::id,
    // but don't use the port API's fallback ID when the property is unreadable.
    endpoint.as_ref().unique_id()
}

#[cfg(test)]
mod tests {
    use super::{EndpointEvent, EndpointIds, PortChange, PortDirection};

    #[test]
    fn endpoint_ids_keep_missing_id_for_a_removal_after_setup_change() {
        let mut ids = EndpointIds::default();
        let input = PortDirection::Input;
        ids.refresh([1, 2], |endpoint| Some(endpoint + 40));
        ids.refresh([], |_| unreachable!());
        assert_eq!(
            ids.change(&1, input, EndpointEvent::Removed, |_| unreachable!()),
            PortChange::Removed {
                id: "41".into(),
                direction: Some(input)
            },
        );
        assert_eq!(
            ids.change(&1, input, EndpointEvent::Removed, |_| unreachable!()),
            PortChange::Overflow,
        );

        ids.refresh([], |_| unreachable!());
        assert_eq!(
            ids.change(&2, input, EndpointEvent::Removed, |_| unreachable!()),
            PortChange::Overflow,
        );
    }

    #[test]
    fn endpoint_ids_replace_changed_ids_and_discard_unreadable_ids() {
        let mut ids = EndpointIds::default();
        let output = PortDirection::Output;
        assert_eq!(
            ids.change(&1, output, EndpointEvent::Added, |_| Some(u32::MAX)),
            PortChange::Added {
                id: "4294967295".into(),
                direction: Some(output)
            },
        );
        assert_eq!(
            ids.change(&1, output, EndpointEvent::Changed, |_| Some(51)),
            PortChange::Changed {
                id: "51".into(),
                direction: Some(output)
            },
        );
        assert_eq!(
            ids.change(&1, output, EndpointEvent::Removed, |_| unreachable!()),
            PortChange::Removed {
                id: "51".into(),
                direction: Some(output)
            },
        );

        ids.refresh([2], |_| Some(42));
        assert_eq!(
            ids.change(&2, output, EndpointEvent::Changed, |_| None),
            PortChange::Rescan,
        );
        assert_eq!(
            ids.change(&2, output, EndpointEvent::Removed, |_| unreachable!()),
            PortChange::Overflow,
        );
    }
}
