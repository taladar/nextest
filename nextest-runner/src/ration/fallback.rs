// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The limits that apply to the tests rationd did not admit (fork-only).
//!
//! While rationd admits the tests, nextest runs up to `ration-test-threads`
//! at once and lifts the `max-threads` of the groups marked
//! `ration-managed`, since rationd's admission is the real limit. A test
//! that runs without a grant, because rationd went away or never answered
//! or refused it, has no such limit; [`FallbackLimits`] gives it the ones it
//! would have had without rationd: the profile's `test-threads` and each
//! managed group's `max-threads`. The tests that run on a grant count
//! toward these limits too, without waiting for them, so that a test let
//! in after rationd was given up waits for the ones still running on their
//! grants.

use crate::config::{
    core::EvaluatableProfile,
    elements::{CustomTestGroup, TestGroup},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};
use tokio::sync::Notify;

/// The limits for the tests that run without rationd's grant.
#[derive(Debug)]
pub(crate) struct FallbackLimits {
    /// The profile's `test-threads`.
    global: Arc<Gate>,
    /// The `max-threads` of each group that rationd manages.
    groups: BTreeMap<CustomTestGroup, Arc<Gate>>,
}

impl FallbackLimits {
    /// The limits of `profile`, at most `test_threads` threads in all (the
    /// run's own limit, which `--test-threads` may lower).
    pub(crate) fn new(profile: &EvaluatableProfile<'_>, test_threads: usize) -> Self {
        let global = Gate::new(profile.test_threads().compute().min(test_threads));
        let groups = profile
            .test_group_config()
            .iter()
            .filter(|(_, config)| config.ration_managed)
            .map(|(name, config)| (name.clone(), Gate::new(config.max_threads.compute())))
            .collect();
        Self { global, groups }
    }

    /// The gates a test of `group` passes, the global one first.
    fn gates(&self, group: &TestGroup) -> impl Iterator<Item = &Arc<Gate>> {
        let group = match group {
            TestGroup::Global => None,
            TestGroup::Custom(name) => self.groups.get(name),
        };
        std::iter::once(&self.global).chain(group)
    }

    /// Counts a test that runs on rationd's grant, without waiting.
    pub(crate) fn enter_granted(&self, group: &TestGroup, threads: usize) -> FallbackPermit {
        FallbackPermit {
            _held: self
                .gates(group)
                .map(|gate| gate.enter_now(threads))
                .collect(),
        }
    }

    /// Waits until a test without rationd's grant fits within the limits.
    ///
    /// Takes the global limit first and then the group's, as nextest's own
    /// queue does; a test that needs more threads than a limit allows gets
    /// in once nothing else holds it.
    pub(crate) async fn enter(&self, group: &TestGroup, threads: usize) -> FallbackPermit {
        let mut held = Vec::with_capacity(2);
        for gate in self.gates(group) {
            held.push(gate.enter(threads).await);
        }
        FallbackPermit { _held: held }
    }
}

/// A test's place within the limits, given back when dropped.
#[derive(Debug)]
pub(crate) struct FallbackPermit {
    /// Kept only to give the threads back when dropped.
    _held: Vec<Held>,
}

/// Threads held within one gate.
#[derive(Debug)]
struct Held {
    gate: Arc<Gate>,
    threads: usize,
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut running = self.gate.lock();
        *running = running.saturating_sub(self.threads);
        drop(running);
        self.gate.freed.notify_waiters();
    }
}

/// A limit on the threads that run at once.
#[derive(Debug)]
struct Gate {
    limit: usize,
    running: Mutex<usize>,
    freed: Notify,
}

impl Gate {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.max(1),
            running: Mutex::new(0),
            freed: Notify::new(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, usize> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds `threads` at once, over the limit if need be.
    fn enter_now(self: &Arc<Self>, threads: usize) -> Held {
        let threads = threads.clamp(1, self.limit);
        *self.lock() += threads;
        Held {
            gate: Arc::clone(self),
            threads,
        }
    }

    /// Holds `threads` once they fit.
    async fn enter(self: &Arc<Self>, threads: usize) -> Held {
        let threads = threads.clamp(1, self.limit);
        loop {
            // Register before looking, so that a release in between wakes
            // this waiter.
            let freed = self.freed.notified();
            {
                let mut running = self.lock();
                if *running + threads <= self.limit {
                    *running += threads;
                    return Held {
                        gate: Arc::clone(self),
                        threads,
                    };
                }
            }
            freed.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A test without a grant waits while the limit is full, granted tests
    /// included, and gets in once one of them ends.
    #[tokio::test]
    async fn a_test_without_a_grant_waits_for_a_free_thread() {
        let gate = Gate::new(2);
        let granted = gate.enter_now(1);
        let first = gate.enter(1).await;
        let waiting = tokio::time::timeout(Duration::from_millis(50), gate.enter(1)).await;
        assert!(waiting.is_err(), "a third test waits while two run");
        drop(granted);
        let second = tokio::time::timeout(Duration::from_secs(5), gate.enter(1))
            .await
            .expect("a freed thread lets the waiting test in");
        assert_eq!(*gate.lock(), 2);
        drop((first, second));
        assert_eq!(*gate.lock(), 0);
    }

    /// Granted tests run over the limit; a test needing more threads than
    /// the limit gets in once nothing else runs.
    #[tokio::test]
    async fn granted_tests_and_wide_tests_never_deadlock() {
        let gate = Gate::new(1);
        let one = gate.enter_now(1);
        let two = gate.enter_now(1);
        assert_eq!(*gate.lock(), 2, "granted tests do not wait");
        drop((one, two));
        let wide = tokio::time::timeout(Duration::from_secs(5), gate.enter(8))
            .await
            .expect("a test wider than the limit runs alone");
        assert_eq!(wide.threads, 1);
    }
}
