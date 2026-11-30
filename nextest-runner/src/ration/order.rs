// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Deciding which tests to start first, from rationd's projected durations.
//!
//! Running the longest tests first keeps a run from ending with one long test
//! that started late. That isn't enough with test groups: a group of many
//! short tests that may only run a few at a time can take longer than any
//! single test. If its tests waited behind longer ones, the run would end with
//! only that group running. So what counts for a test in a group is how long
//! the whole group still needs.
//!
//! Starting the tests of a group early doesn't hold up other tests. Once the
//! group is full, `future_queue_grouped` sets its tests aside, and goes on
//! with the tests after them.

use std::{collections::HashMap, hash::Hash, time::Duration};

/// What is known about a test before it runs.
#[derive(Clone, Debug)]
pub(crate) struct TestTiming<G> {
    /// The projected duration, or `None` if nothing is known about the test.
    pub(crate) duration: Option<Duration>,
    /// The number of threads the test requires.
    pub(crate) threads_required: usize,
    /// The group the test is in and the number of threads the group may use.
    pub(crate) group: Option<(G, usize)>,
}

/// Returns for each test how long the run needs at least from its start: the
/// duration of the test, or the time that its group needs for it and for the
/// group's tests after it, whichever is longer.
///
/// Tests with a longer time should start earlier. `tests` must be in the order
/// in which the tests of each group are going to start. A test about which
/// nothing is known may be long, so it gets the longest time. It doesn't count
/// toward the time of its group.
pub(crate) fn remaining_times<G: Eq + Hash>(tests: &[TestTiming<G>]) -> Vec<Duration> {
    // The work left in each group, in seconds times threads.
    let mut group_work: HashMap<&G, f64> = HashMap::new();
    let mut times: Vec<Duration> = tests
        .iter()
        .rev()
        .map(|test| {
            let Some(duration) = test.duration else {
                return Duration::MAX;
            };
            let Some((group, max_threads)) = &test.group else {
                return duration;
            };
            // A test that requires more threads than its group has runs alone.
            let max_threads = (*max_threads).max(1);
            let threads = test.threads_required.min(max_threads);
            let work = group_work.entry(group).or_default();
            *work += duration.as_secs_f64() * threads as f64;
            let group_time =
                Duration::try_from_secs_f64(*work / max_threads as f64).unwrap_or(Duration::MAX);
            duration.max(group_time)
        })
        .collect();
    times.reverse();
    times
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cmp::Reverse, collections::BTreeMap};

    fn timing(
        secs: u64,
        threads_required: usize,
        group: Option<(&'static str, usize)>,
    ) -> TestTiming<&'static str> {
        TestTiming {
            duration: Some(Duration::from_secs(secs)),
            threads_required,
            group,
        }
    }

    fn secs(times: &[Duration]) -> Vec<u64> {
        times.iter().map(Duration::as_secs).collect()
    }

    #[test]
    fn grouped_tests_count_what_their_group_still_needs() {
        let e2e = Some(("e2e", 2));
        let gpu = Some(("gpu", 1));
        let tests = [
            timing(100, 1, None),
            timing(40, 1, e2e),
            timing(30, 1, gpu),
            timing(20, 1, e2e),
            timing(20, 1, e2e),
            timing(10, 1, gpu),
        ];
        assert_eq!(
            secs(&remaining_times(&tests)),
            // For e2e, (40 + 20 + 20) / 2, (20 + 20) / 2, and the last test's
            // own duration, since it takes longer than 20 / 2.
            [100, 40, 40, 20, 20, 10]
        );
    }

    #[test]
    fn threads_required_count_toward_the_group() {
        let group = Some(("g", 4));
        let tests = [
            timing(10, 2, group),
            timing(10, 2, group),
            // More than the group has: limited to 4.
            timing(10, 100, group),
            timing(10, 1, Some(("empty", 0))),
        ];
        assert_eq!(secs(&remaining_times(&tests)), [20, 15, 10, 10]);
    }

    #[test]
    fn unknown_tests_come_first_and_do_not_count_toward_their_group() {
        let group = Some(("g", 1));
        let unknown = TestTiming {
            duration: None,
            threads_required: 1,
            group,
        };
        let times = remaining_times(&[timing(10, 1, group), unknown]);
        assert_eq!(times, [Duration::from_secs(10), Duration::MAX]);
        assert!(remaining_times::<&str>(&[]).is_empty());
    }

    /// Returns how long the tests take when started in the given order, the
    /// way `future_queue_grouped` does it: a test whose group is full is set
    /// aside, and starts before any later test as soon as the group has space.
    fn simulate(tests: &[TestTiming<&'static str>], order: &[usize], threads: usize) -> u64 {
        let mut pending = order.to_vec();
        let mut running: Vec<(u64, usize)> = Vec::new();
        let mut now = 0;
        loop {
            let mut used: BTreeMap<&str, usize> = BTreeMap::new();
            for (_, index) in &running {
                if let Some((group, _)) = tests[*index].group {
                    *used.entry(group).or_default() += 1;
                }
            }
            pending.retain(|index| {
                if running.len() == threads {
                    return true;
                }
                if let Some((group, max)) = tests[*index].group {
                    let used = used.entry(group).or_default();
                    if *used == max {
                        return true;
                    }
                    *used += 1;
                }
                let duration = tests[*index].duration.expect("known").as_secs();
                running.push((now + duration, *index));
                false
            });
            let Some(next) = running.iter().map(|(end, _)| *end).min() else {
                return now;
            };
            now = next;
            running.retain(|(end, _)| *end > now);
        }
    }

    #[test]
    fn a_slow_group_of_short_tests_does_not_run_last() {
        // Like the suite that showed the problem: a group of short tests, 3 at
        // a time, needs 22 minutes, while the other tests are mostly longer
        // and leave enough threads for it.
        let mut tests = Vec::new();
        tests.extend((0..60).map(|_| timing(170, 1, None)));
        tests.extend((0..60).map(|_| timing(30, 1, Some(("gpu", 2)))));
        tests.extend((0..220).map(|_| timing(18, 1, Some(("e2e", 3)))));
        let floor = 220 * 18 / 3;

        let mut longest_first: Vec<usize> = (0..tests.len()).collect();
        longest_first.sort_by_key(|index| Reverse(tests[*index].duration));
        let sorted: Vec<_> = longest_first.iter().map(|i| tests[*i].clone()).collect();
        let times = remaining_times(&sorted);
        let mut by_time: Vec<(Duration, usize)> =
            times.into_iter().zip(longest_first.clone()).collect();
        by_time.sort_by_key(|(time, _)| Reverse(*time));
        let by_time: Vec<usize> = by_time.into_iter().map(|(_, index)| index).collect();

        let before = simulate(&tests, &longest_first, 12);
        let after = simulate(&tests, &by_time, 12);
        assert!(
            before > floor + 300,
            "longest first is well above the floor of {floor} s: {before} s"
        );
        assert!(
            after < floor + 60,
            "now the run takes about as long as the group: {after} s of {floor} s"
        );
    }
}
