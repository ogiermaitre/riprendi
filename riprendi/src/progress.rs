//! Progress reporting for long operations, without exposing the display library.

use indicatif::ProgressBar;
use std::borrow::Cow;

/// Reports how far a long operation, such as a verification, has got.
///
/// Verifiers receive one: when the session shows progress, it drives the download's progress
/// bar; otherwise every call does nothing. Cloning is cheap and clones report to the same bar.
#[derive(Clone, Debug, Default)]
pub struct Progress {
    bar: Option<ProgressBar>,
}

impl Progress {
    /// Reports to `bar`, or nowhere.
    pub(crate) fn new(bar: Option<ProgressBar>) -> Self {
        Self { bar }
    }

    /// A handle that displays nothing, for calling a verifier directly.
    pub fn hidden() -> Self {
        Self::default()
    }

    /// Sets the text shown next to the bar.
    pub fn set_message(&self, message: impl Into<Cow<'static, str>>) {
        if let Some(bar) = &self.bar {
            bar.set_message(message);
        }
    }

    /// Starts a new count towards `total` units (usually bytes), from zero.
    pub fn set_length(&self, total: u64) {
        if let Some(bar) = &self.bar {
            bar.set_length(total);
            bar.set_position(0);
        }
    }

    /// Advances the count by `n` units.
    pub fn inc(&self, n: u64) {
        if let Some(bar) = &self.bar {
            bar.inc(n);
        }
    }
}
