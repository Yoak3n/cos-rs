//! A task owns the capability. Only a pending read may outlive its lease.
use super::{Failure, Grant, Object};
use std::{
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

struct State {
    until: Instant,
    grants: Vec<Grant>,
    objects: Option<Vec<Arc<Object>>>,
}
impl State {
    fn live(&self, now: Instant) -> bool {
        now < self.until && self.objects.is_some() && !self.grants.iter().any(Grant::revoked)
    }
}
pub(super) struct Lease(Mutex<State>);
static LIVE: Mutex<Vec<Weak<Lease>>> = Mutex::new(Vec::new());

impl Lease {
    pub(super) fn new(
        objects: Vec<Arc<Object>>,
        grant: Grant,
        now: Instant,
    ) -> Result<Arc<Self>, Failure> {
        let lease = Arc::new(Self(Mutex::new(State {
            until: now + Duration::from_secs(60),
            grants: vec![grant],
            objects: Some(objects),
        })));
        let mut live = LIVE.lock().unwrap();
        if live.is_empty() {
            std::thread::Builder::new()
                .name("scene-leases".into())
                .spawn(|| {
                    loop {
                        std::thread::sleep(Duration::from_secs(1));
                        let tasks = {
                            let mut registry = LIVE.lock().unwrap();
                            registry.retain(|w| w.strong_count() > 0);
                            if registry.is_empty() {
                                break;
                            }
                            registry
                                .iter()
                                .filter_map(Weak::upgrade)
                                .collect::<Vec<_>>()
                        };
                        for task in tasks {
                            task.sweep(Instant::now())
                        }
                    }
                })
                .map_err(|_| Failure::Budget)?;
        }
        live.push(Arc::downgrade(&lease));
        Ok(lease)
    }
    pub(super) fn sweep(&self, now: Instant) {
        let mut state = self.0.lock().unwrap();
        if !state.live(now) {
            let expired = state.objects.take();
            drop(state);
            drop(expired);
        }
    }
    pub(super) fn check(&self, now: Instant) -> Result<(), Failure> {
        self.0
            .lock()
            .unwrap()
            .live(now)
            .then_some(())
            .ok_or(Failure::NeedsScene)
    }
    pub(super) fn renew(&self, now: Instant, waiting: bool) -> Result<(), Failure> {
        let mut state = self.0.lock().unwrap();
        if !state.live(now) {
            return Err(Failure::NeedsScene);
        }
        state.until = now + Duration::from_secs(if waiting { 300 } else { 90 });
        Ok(())
    }
    pub(super) fn append(&self, objects: Vec<Arc<Object>>, grant: Grant) -> Result<(), Failure> {
        let mut state = self.0.lock().unwrap();
        if !state.live(Instant::now()) || grant.revoked() {
            return Err(Failure::NeedsScene);
        }
        state
            .objects
            .as_mut()
            .ok_or(Failure::NeedsScene)?
            .extend(objects);
        state.grants.push(grant);
        Ok(())
    }
    pub(super) fn read(&self) -> Result<Vec<Arc<Object>>, Failure> {
        let state = self.0.lock().unwrap();
        if !state.live(Instant::now()) {
            return Err(Failure::NeedsScene);
        }
        state.objects.clone().ok_or(Failure::NeedsScene)
    }
}
