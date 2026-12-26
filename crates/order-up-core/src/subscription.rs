//! Offline validation of one subscription window. No collection or selection.
//!
//! The caller must independently establish the expected binding and authenticate
//! the producer. Matching fields alone cannot prove the identity of a login.
//! Keep inputs out of diagnostics. Only the verdict is safe to report.

use std::num::NonZeroU16;

/// Exact, opaque keys. A change of login must also change its generation.
/// The window duration distinguishes different limits in the same bucket.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Binding<'a> {
    pub tenant: &'a str,
    pub target: &'a str,
    pub provider: &'a str,
    pub runner: &'a str,
    pub login_generation: &'a str,
    pub model: &'a str,
    pub bucket: &'a str,
    pub window_secs: u64,
}

impl Binding<'_> {
    fn is_complete(&self) -> bool {
        self.window_secs > 0
            && [
                self.tenant,
                self.target,
                self.provider,
                self.runner,
                self.login_generation,
                self.model,
                self.bucket,
            ]
            .iter()
            .all(|key| !key.is_empty() && key.trim() == *key && !key.contains(char::is_control))
    }
}

#[derive(Clone, Copy)]
pub enum Entitlement {
    Subscription,
    Metered,
    Unknown,
}

/// A single observation. All timestamps are Unix seconds.
#[derive(Clone, Copy)]
pub struct Snapshot<'a> {
    pub binding: Binding<'a>,
    pub entitlement: Entitlement,
    pub observed_at: u64,
    pub expires_at: u64,
    pub resets_at: u64,
    /// 0 through 10,000 inclusive. Missing measurements remain unknown.
    pub remaining_bps: Option<u16>,
}

pub struct Expectation<'a> {
    pub binding: Binding<'a>,
    /// Exclusive age limit set independently of the producer's expiry.
    pub max_age_secs: u64,
}

#[derive(Default)]
pub enum Validator<'a> {
    #[default]
    Disabled,
    Offline(Expectation<'a>),
}

/// Evidence for this window only. Other applicable limits may still be exhausted.
#[derive(Debug, PartialEq, Eq)]
pub enum Window {
    Exhausted,
    RemainingBps(NonZeroU16),
}

/// Fixed reasons carry no account, binding or provider-supplied text.
#[derive(Debug, PartialEq, Eq)]
pub enum Rejection {
    Disabled,
    MissingSnapshot,
    InvalidBinding,
    BindingMismatch,
    UnverifiedSubscription,
    InvalidWindow,
    FutureObservation,
    Stale,
    Reset,
    MissingMeasurement,
    InvalidMeasurement,
}

impl Validator<'_> {
    /// Evaluate at the supplied instant. Expiry, maximum age and reset each
    /// independently invalidate the observation, including a measured zero.
    pub fn validate(&self, snapshot: Option<&Snapshot<'_>>, now: u64) -> Result<Window, Rejection> {
        let Self::Offline(expected) = self else {
            return Err(Rejection::Disabled);
        };
        let sample = snapshot.ok_or(Rejection::MissingSnapshot)?;
        if !expected.binding.is_complete() || !sample.binding.is_complete() {
            return Err(Rejection::InvalidBinding);
        }
        if sample.binding != expected.binding {
            return Err(Rejection::BindingMismatch);
        }
        if !matches!(sample.entitlement, Entitlement::Subscription) {
            return Err(Rejection::UnverifiedSubscription);
        }
        let age = now
            .checked_sub(sample.observed_at)
            .ok_or(Rejection::FutureObservation)?;
        if sample.expires_at <= sample.observed_at
            || sample.resets_at <= sample.observed_at
            || sample.resets_at - sample.observed_at > expected.binding.window_secs
        {
            return Err(Rejection::InvalidWindow);
        }
        if now >= sample.resets_at {
            return Err(Rejection::Reset);
        }
        if now >= sample.expires_at || age >= expected.max_age_secs {
            return Err(Rejection::Stale);
        }
        match sample.remaining_bps {
            None => Err(Rejection::MissingMeasurement),
            Some(remaining) if remaining > 10_000 => Err(Rejection::InvalidMeasurement),
            Some(remaining) => {
                Ok(NonZeroU16::new(remaining).map_or(Window::Exhausted, Window::RemainingBps))
            }
        }
    }
}

#[cfg(test)]
mod tests;
