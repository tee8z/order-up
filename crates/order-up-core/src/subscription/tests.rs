use super::*;

const BINDING: Binding<'static> = Binding {
    tenant: "tenant-fixture",
    target: "target-a",
    provider: "provider-a",
    runner: "runner-a",
    login_generation: "generation-a",
    model: "model-a",
    bucket: "bucket-a",
    window_secs: 600,
};

const SAMPLE: Snapshot<'static> = Snapshot {
    binding: BINDING,
    entitlement: Entitlement::Subscription,
    observed_at: 1_000,
    expires_at: 1_120,
    resets_at: 1_600,
    remaining_bps: Some(3_750),
};

fn offline(binding: Binding<'static>) -> Validator<'static> {
    Validator::Offline(Expectation {
        binding,
        max_age_secs: 60,
    })
}

#[test]
fn disabled_by_default_even_with_complete_evidence() {
    assert_eq!(
        Validator::default().validate(Some(&SAMPLE), 1_000),
        Err(Rejection::Disabled)
    );
    assert_eq!(
        offline(BINDING).validate(None, 1_000),
        Err(Rejection::MissingSnapshot)
    );
}

#[test]
fn binding_is_exact_and_rejections_disclose_no_identifiers() {
    let validator = offline(BINDING);
    for binding in [
        Binding {
            tenant: "other",
            ..BINDING
        },
        Binding {
            target: "target-b",
            ..BINDING
        },
        Binding {
            provider: "provider-b",
            ..BINDING
        },
        Binding {
            runner: "runner-b",
            ..BINDING
        },
        Binding {
            login_generation: "generation-b",
            ..BINDING
        },
        Binding {
            model: "model-b",
            ..BINDING
        },
        Binding {
            bucket: "bucket-b",
            ..BINDING
        },
        Binding {
            window_secs: 601,
            ..BINDING
        },
    ] {
        let sample = Snapshot { binding, ..SAMPLE };
        let result = validator.validate(Some(&sample), 1_000);
        assert_eq!(result, Err(Rejection::BindingMismatch));
        assert_eq!(format!("{result:?}"), "Err(BindingMismatch)");
    }
}

#[test]
fn login_replacement_invalidates_a_still_fresh_sample_on_the_same_runner() {
    let replacement = Binding {
        login_generation: "replacement",
        ..BINDING
    };
    let validator = offline(replacement);
    let previous = Snapshot {
        remaining_bps: Some(0),
        ..SAMPLE
    };
    assert_eq!(
        validator.validate(Some(&previous), 1_001),
        Err(Rejection::BindingMismatch)
    );
    let current = Snapshot {
        binding: replacement,
        ..SAMPLE
    };
    assert_eq!(
        validator.validate(Some(&current), 1_001),
        Ok(Window::RemainingBps(NonZeroU16::new(3_750).unwrap()))
    );
}

#[test]
fn equally_incomplete_bindings_cannot_match() {
    for binding in [
        Binding {
            tenant: "",
            ..BINDING
        },
        Binding {
            target: "  ",
            ..BINDING
        },
        Binding {
            login_generation: "",
            ..BINDING
        },
        Binding {
            runner: "runner-a ",
            ..BINDING
        },
        Binding {
            bucket: "bucket\nhidden",
            ..BINDING
        },
        Binding {
            window_secs: 0,
            ..BINDING
        },
    ] {
        let sample = Snapshot { binding, ..SAMPLE };
        assert_eq!(
            offline(binding).validate(Some(&sample), 1_000),
            Err(Rejection::InvalidBinding)
        );
    }
}

#[test]
fn paid_or_unknown_entitlement_cannot_establish_capacity() {
    for entitlement in [Entitlement::Metered, Entitlement::Unknown] {
        let sample = Snapshot {
            entitlement,
            ..SAMPLE
        };
        assert_eq!(
            offline(BINDING).validate(Some(&sample), 1_000),
            Err(Rejection::UnverifiedSubscription)
        );
    }
}

#[test]
fn only_a_measured_zero_establishes_exhaustion() {
    let validator = offline(BINDING);
    let measure = |remaining_bps| {
        validator.validate(
            Some(&Snapshot {
                remaining_bps,
                ..SAMPLE
            }),
            1_000,
        )
    };
    assert_eq!(measure(None), Err(Rejection::MissingMeasurement));
    assert_eq!(measure(Some(0)), Ok(Window::Exhausted));
    for value in [1, 3_750, 10_000] {
        assert_eq!(
            measure(Some(value)),
            Ok(Window::RemainingBps(NonZeroU16::new(value).unwrap()))
        );
    }
    assert_eq!(measure(Some(10_001)), Err(Rejection::InvalidMeasurement));
}

#[test]
fn earliest_deadline_invalidates_both_capacity_and_exhaustion() {
    let validator = offline(BINDING);
    for remaining_bps in [Some(0), Some(1)] {
        let sample = Snapshot {
            remaining_bps,
            ..SAMPLE
        };
        let check = |sample: &Snapshot<'_>, now| validator.validate(Some(sample), now);
        assert_eq!(check(&sample, 999), Err(Rejection::FutureObservation));
        assert!(check(&sample, 1_059).is_ok());
        assert_eq!(check(&sample, 1_060), Err(Rejection::Stale));

        let expired = Snapshot {
            expires_at: 1_010,
            ..sample
        };
        assert!(check(&expired, 1_009).is_ok());
        assert_eq!(check(&expired, 1_010), Err(Rejection::Stale));

        let reset = Snapshot {
            resets_at: 1_020,
            ..sample
        };
        assert!(check(&reset, 1_019).is_ok());
        assert_eq!(check(&reset, 1_020), Err(Rejection::Reset));
    }
}

#[test]
fn invalid_intervals_fail_closed_without_timestamp_overflow() {
    for (expires_at, resets_at) in [
        (999, 1_001),
        (1_000, 1_001),
        (1_120, 999),
        (1_120, 1_000),
        (1_120, 1_601),
        (1_120, u64::MAX),
    ] {
        let sample = Snapshot {
            expires_at,
            resets_at,
            ..SAMPLE
        };
        assert_eq!(
            offline(BINDING).validate(Some(&sample), 1_000),
            Err(Rejection::InvalidWindow)
        );
    }
    let sample = Snapshot {
        observed_at: u64::MAX - 1,
        expires_at: u64::MAX,
        resets_at: u64::MAX,
        ..SAMPLE
    };
    assert!(offline(BINDING)
        .validate(Some(&sample), u64::MAX - 1)
        .is_ok());
}

// Synthetic inputs for one requested runner/model/window. The fixture assumes
// an independent registry, fresh generations and an authenticated channel.
// None of those guarantees come from Validator or the snapshot.
#[derive(Default)]
struct Registry {
    candidates: Vec<Binding<'static>>,
}

enum Origin {
    Authenticated,
    Untrusted,
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    UntrustedOrigin,
    Unbound,
    Ambiguous,
    Validation(Rejection),
}

impl Registry {
    fn receive(&self, origin: Origin, sample: &Snapshot<'_>, now: u64) -> Result<Window, Refusal> {
        if matches!(origin, Origin::Untrusted) {
            return Err(Refusal::UntrustedOrigin);
        }
        // Resolve at delivery. Never let the payload pick a candidate.
        let expected = match self.candidates.as_slice() {
            [] => return Err(Refusal::Unbound),
            [only] => *only,
            _ => return Err(Refusal::Ambiguous),
        };
        offline(expected)
            .validate(Some(sample), now)
            .map_err(Refusal::Validation)
    }
}

#[test]
fn matching_fields_cannot_authenticate_a_measurement() {
    let registry = Registry {
        candidates: vec![BINDING],
    };
    let forged = Snapshot {
        remaining_bps: Some(0),
        ..SAMPLE
    };
    // Even an independent expectation cannot detect a forged matching claim.
    assert_eq!(
        offline(BINDING).validate(Some(&forged), 1_001),
        Ok(Window::Exhausted)
    );
    let denied = registry.receive(Origin::Untrusted, &forged, 1_001);
    assert_eq!(denied, Err(Refusal::UntrustedOrigin));
    assert_eq!(format!("{denied:?}"), "Err(UntrustedOrigin)");

    let foreign = Snapshot {
        binding: Binding {
            tenant: "foreign-tenant",
            ..BINDING
        },
        ..forged
    };
    // Copying the claim into the expectation also hides a scope mismatch.
    assert_eq!(
        offline(foreign.binding).validate(Some(&foreign), 1_001),
        Ok(Window::Exhausted)
    );
    let mismatch = registry.receive(Origin::Authenticated, &foreign, 1_001);
    assert_eq!(
        mismatch,
        Err(Refusal::Validation(Rejection::BindingMismatch))
    );
    assert_eq!(format!("{mismatch:?}"), "Err(Validation(BindingMismatch))");
}

#[test]
fn delayed_results_require_the_current_login_even_when_the_first_account_returns() {
    let slot = |login_generation| Binding {
        login_generation,
        ..BINDING
    };
    let reading = |generation, observed_at| Snapshot {
        binding: slot(generation),
        observed_at,
        ..SAMPLE
    };
    let available = Ok(Window::RemainingBps(NonZeroU16::new(3_750).unwrap()));
    let mut registry = Registry::default();
    registry.candidates.push(slot("a-1"));
    let first = reading("a-1", 1_000);
    assert_eq!(
        registry.receive(Origin::Authenticated, &first, 1_000),
        available
    );

    // Logout revokes A. An interrupted replacement never publishes B's first generation.
    registry.candidates.clear();
    let interrupted = reading("b-1", 1_001);
    for sample in [first, interrupted] {
        assert_eq!(
            registry.receive(Origin::Authenticated, &sample, 1_001),
            Err(Refusal::Unbound)
        );
    }
    registry.candidates.push(slot("b-2"));
    let second = reading("b-2", 1_002);
    assert_eq!(
        registry.receive(Origin::Authenticated, &second, 1_002),
        available
    );

    // Restart loses continuity. Re-enrolling A on the same slot issues a new generation.
    let mut restarted = Registry::default();
    assert_eq!(
        restarted.receive(Origin::Authenticated, &second, 1_003),
        Err(Refusal::Unbound)
    );
    restarted.candidates.push(slot("a-2"));
    for delayed in [first, interrupted, second] {
        assert_eq!(
            restarted.receive(Origin::Authenticated, &delayed, 1_004),
            Err(Refusal::Validation(Rejection::BindingMismatch))
        );
    }
    let current = reading("a-2", 1_004);
    assert_eq!(
        restarted.receive(Origin::Authenticated, &current, 1_004),
        available
    );
}

#[test]
fn a_matching_payload_cannot_resolve_ambiguous_scope_or_bucket() {
    for other in [
        Binding {
            target: "other-target",
            ..BINDING
        },
        Binding {
            bucket: "other-bucket",
            ..BINDING
        },
    ] {
        let mut registry = Registry {
            candidates: vec![BINDING, other],
        };
        assert_eq!(
            registry.receive(Origin::Authenticated, &SAMPLE, 1_001),
            Err(Refusal::Ambiguous)
        );
        registry.candidates.truncate(1);
        assert_eq!(
            registry.receive(Origin::Authenticated, &SAMPLE, 1_001),
            Ok(Window::RemainingBps(NonZeroU16::new(3_750).unwrap()))
        );
    }
}

#[test]
fn authenticated_delivery_preserves_observation_time_and_measurement() {
    let registry = Registry {
        candidates: vec![BINDING],
    };
    let cached = Snapshot {
        observed_at: 1_010,
        ..SAMPLE
    };
    let receive = |sample, now| registry.receive(Origin::Authenticated, sample, now);
    assert_eq!(
        receive(&cached, 1_040),
        Ok(Window::RemainingBps(NonZeroU16::new(3_750).unwrap()))
    );
    let invalid = Snapshot {
        remaining_bps: Some(u16::MAX),
        ..cached
    };
    assert_eq!(
        receive(&invalid, 1_040),
        Err(Refusal::Validation(Rejection::InvalidMeasurement))
    );
    assert_eq!(
        receive(&cached, 1_070),
        Err(Refusal::Validation(Rejection::Stale))
    );
}
