// Conversion of lib/config/migrations_test.go.

use crate::migrations::MIGRATIONS;
use crate::{Configuration, OptionsConfiguration};

#[test]
fn test_migrate_crash_reporting() {
    // When migrating from pre-crash-reporting configs, crash reporting is
    // enabled if global discovery is enabled or if usage reporting is
    // enabled (not just undecided).
    let opts = |ur_accepted: i64, global_ann_enabled: bool| OptionsConfiguration {
        ur_accepted,
        global_ann_enabled,
        ..Default::default()
    };
    let cases = [
        (opts(0, true), true),
        (opts(-1, true), true),
        (opts(1, true), true),
        (opts(0, false), false),
        (opts(-1, false), false),
        (opts(1, false), true),
    ];

    for (i, (opts, enabled)) in cases.into_iter().enumerate() {
        let mut cfg = Configuration {
            version: 28,
            options: opts,
            ..Default::default()
        };
        MIGRATIONS.lock().unwrap().apply(&mut cfg);
        assert_eq!(
            cfg.options.cr_enabled, enabled,
            "{i}: unexpected result, CREnabled: {} != {enabled}",
            cfg.options.cr_enabled
        );
    }
}

#[test]
fn test_migrate_reconnect_interval() {
    let cases = [(60, 20), (120, 40), (25, 10), (5, 5)];

    for (i, (old_interval, expected_new_interval)) in cases.into_iter().enumerate() {
        let mut cfg = Configuration {
            version: 51,
            options: OptionsConfiguration {
                reconnect_interval_s: old_interval,
                ..Default::default()
            },
            ..Default::default()
        };
        MIGRATIONS.lock().unwrap().apply(&mut cfg);
        assert_eq!(
            cfg.options.reconnect_interval_s, expected_new_interval,
            "{i}: unexpected result, ReconnectIntervalS: {} != {expected_new_interval}",
            cfg.options.reconnect_interval_s
        );
    }
}
