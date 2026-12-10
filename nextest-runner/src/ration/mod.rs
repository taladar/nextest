// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Admission of tests by rationd, an optional machine-wide resource broker.
//!
//! This is a fork-only feature. rationd hands out grants by live CPU, memory,
//! GPU, and I/O pressure, projected from the history of earlier runs, so that
//! test runs, builds, and other heavy work on one machine queue instead of
//! running all at once.
//!
//! **Entirely optional.** Without rationd (no socket, no permission to open
//! it, an incompatible protocol version, a non-Unix platform, or
//! `NEXTEST_RATION=0`), [`RationClient::connect`] returns `None` after one
//! debug log line, and nextest behaves exactly as without this module. If
//! rationd goes away in the middle of a run, the remaining tests run without
//! admission after one warning, within the limits they would have had
//! without rationd ([`FallbackLimits`]). A refusal is no such case: a full
//! queue makes the test ask again later, and any other refusal fails the
//! test with rationd's message.

mod fallback;
mod imp;
mod measure;
mod order;

pub(crate) use fallback::{FallbackLimits, FallbackPermit};
pub(crate) use imp::*;
#[cfg(unix)]
pub(crate) use measure::run_measured;
pub(crate) use measure::{MEASURE_ENV, Measurement};
pub(crate) use order::{TestTiming, remaining_times};
