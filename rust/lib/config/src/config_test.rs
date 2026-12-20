// Conversion of lib/config/config_test.go.

use std::collections::{BTreeMap, HashMap};
use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use go::chan::{Receiver, bounded};
use go::context::{self, CancelFunc};
use go::errors::Error;
use protocol::DeviceID;
use serde_json::Value;

use crate::config::{
    ERR_FOLDER_ID_DUPLICATE, ERR_FOLDER_PATH_EMPTY, filter_url_scheme_prefix, hostname,
};
use crate::folderconfiguration::MAX_CONCURRENT_WRITES_DEFAULT;
use crate::guiconfiguration::bcrypt_generate_from_password;
use crate::migrations::{Migration, migrate_to_config_v14};
use crate::*;

pub(crate) fn device1() -> DeviceID {
    protocol::device_id_from_string("AIR6LPZ7K4PTTUXQSMUUCPQ5YWOEDFIIQJUG7772YQXXR5YD6AWQ").unwrap()
}
pub(crate) fn device2() -> DeviceID {
    protocol::device_id_from_string(
        "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY",
    )
    .unwrap()
}
pub(crate) fn device3() -> DeviceID {
    protocol::device_id_from_string(
        "LGFPDIT-7SKNNJL-VJZA4FC-7QNCRKA-CE753K7-2BW5QDK-2FOZ7FR-FEP57QJ",
    )
    .unwrap()
}
pub(crate) fn device4() -> DeviceID {
    protocol::device_id_from_string(
        "P56IOI7-MZJNU2Y-IQGDREY-DM2MGTI-MGL3BXN-PQ6W5BM-TBBZ4TJ-XZWICQ2",
    )
    .unwrap()
}

/// Go's `testdata`, read in place.
const TESTDATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../lib/config/testdata");

/// Go's `testFs`, filled from testdata by `init`.
static TEST_FS: LazyLock<Arc<dyn fs::Filesystem>> = LazyLock::new(|| {
    let test_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        &(rand::string(32) + "?content=true"),
        &[],
    );
    load_test_files(&*test_fs);
    test_fs
});

fn test_fs() -> &'static dyn fs::Filesystem {
    &**TEST_FS
}

#[test]
fn test_default_values() {
    let size = parse_size("1%").unwrap();
    let mut expected = Configuration {
        version: CURRENT_VERSION,
        folders: vec![],
        options: OptionsConfiguration {
            raw_listen_addresses: vec!["default".into()],
            raw_global_ann_servers: vec!["default".into()],
            global_ann_enabled: true,
            local_ann_enabled: true,
            local_ann_port: 21027,
            local_ann_mc_addr: "[ff12::8384]:21027".into(),
            max_send_kbps: 0,
            max_recv_kbps: 0,
            reconnect_interval_s: 20,
            relays_enabled: true,
            relay_reconnect_interval_m: 10,
            start_browser: true,
            nat_enabled: true,
            nat_lease_m: 60,
            nat_renewal_m: 30,
            nat_timeout_s: 10,
            auto_upgrade_interval_h: 12,
            keep_temporaries_h: 24,
            progress_update_interval_s: 5,
            limit_bandwidth_in_lan: false,
            min_home_disk_free: Size {
                value: 1.0,
                unit: "%".into(),
            },
            ur_url: "https://data.syncthing.net/newdata".into(),
            ur_initial_delay_s: 1800,
            releases_url: "https://upgrades.syncthing.net/meta.json".into(),
            always_local_nets: vec![],
            overwrite_remote_dev_names: false,
            temp_index_min_blocks: 10,
            unacked_notification_ids: vec!["authenticationUserAndPassword".into()],
            set_low_priority: true,
            cr_url: "https://crash.syncthing.net/newcrash".into(),
            cr_enabled: true,
            stun_keepalive_start_s: 180,
            stun_keepalive_min_s: 20,
            raw_stun_servers: vec!["default".into()],
            announce_lan_addresses: true,
            feature_flags: vec![],
            audit_enabled: false,
            audit_file: "".into(),
            connection_priority_tcp_lan: 10,
            connection_priority_quic_lan: 20,
            connection_priority_tcp_wan: 30,
            connection_priority_quic_wan: 40,
            connection_priority_relay: 50,
            ..Default::default()
        },
        defaults: Defaults {
            folder: FolderConfiguration {
                ignore_patterns: vec![],
                filesystem_type: FILESYSTEM_TYPE_BASIC,
                path: "".into(),
                r#type: FOLDER_TYPE_SEND_RECEIVE,
                devices: vec![FolderDeviceConfiguration {
                    device_id: device1(),
                    ..Default::default()
                }],
                rescan_interval_s: 3600,
                fs_watcher_enabled: true,
                fs_watcher_delay_s: 10.0,
                ignore_perms: false,
                puller_delay_s: 1.0,
                auto_normalize: true,
                min_disk_free: size,
                versioning: VersioningConfiguration {
                    fs_type: FILESYSTEM_TYPE_BASIC,
                    cleanup_interval_s: 3600,
                    params: BTreeMap::new(),
                    ..Default::default()
                },
                max_conflicts: 10,
                marker_name: ".stfolder".into(),
                max_concurrent_writes: MAX_CONCURRENT_WRITES_DEFAULT,
                xattr_filter: XattrFilter {
                    entries: vec![],
                    max_single_entry_size: 1024,
                    max_total_size: 4096,
                },
                block_indexing: true,
                ..Default::default()
            },
            device: DeviceConfiguration {
                addresses: vec!["dynamic".into()],
                allowed_networks: vec![],
                compression: COMPRESSION_METADATA,
                ignored_folders: vec![],
                ..Default::default()
            },
            ignores: Ignores { lines: vec![] },
        },
        ignored_devices: vec![],
        ..Default::default()
    };
    expected.devices = vec![expected.defaults.device.copy()];
    expected.devices[0].device_id = device1();
    expected.devices[0].name = hostname().unwrap_or_default();

    let mut cfg = new(device1());
    cfg.gui = GUIConfiguration::default();
    cfg.ldap = LDAPConfiguration::default();

    assert_eq!(expected, cfg, "Default config differs");
}

#[test]
fn test_device_config() {
    for i in OLDEST_HANDLED_VERSION..=CURRENT_VERSION {
        let cfg_file = format!("v{i}.xml");
        if let Err(err) = test_fs().stat(&cfg_file)
            && go::errors::is_not_exist(&err)
        {
            continue;
        }

        let _ = test_fs().remove_all(DEFAULT_MARKER_NAME);
        let wr = copy_and_load(test_fs(), &cfg_file, device1()).unwrap();

        let err = test_fs().stat(DEFAULT_MARKER_NAME);
        if i < 6 {
            err.unwrap();
        } else if i >= 6 {
            assert!(err.is_err(), "Unexpected file");
        }

        // Go reads the wrapper's cfg field; RawCopy returns a copy of it.
        let cfg = wr.raw_copy();

        let expected_folders = vec![FolderConfiguration {
            ignore_patterns: vec![],
            id: "test".into(),
            filesystem_type: FILESYSTEM_TYPE_BASIC,
            path: "testdata".into(),
            devices: vec![
                FolderDeviceConfiguration {
                    device_id: device1(),
                    ..Default::default()
                },
                FolderDeviceConfiguration {
                    device_id: device4(),
                    ..Default::default()
                },
            ],
            r#type: FOLDER_TYPE_SEND_ONLY,
            rescan_interval_s: 600,
            fs_watcher_enabled: true,
            fs_watcher_delay_s: 10.0,
            copiers: 0,
            hashers: 0,
            puller_delay_s: 1.0,
            auto_normalize: true,
            min_disk_free: Size {
                value: 1.0,
                unit: "%".into(),
            },
            max_conflicts: -1,
            versioning: VersioningConfiguration {
                cleanup_interval_s: 3600,
                fs_type: FILESYSTEM_TYPE_BASIC,
                params: BTreeMap::new(),
                ..Default::default()
            },
            marker_name: DEFAULT_MARKER_NAME.into(),
            junctions_as_dirs: true,
            max_concurrent_writes: MAX_CONCURRENT_WRITES_DEFAULT,
            xattr_filter: XattrFilter {
                max_single_entry_size: 1024,
                max_total_size: 4096,
                entries: vec![],
            },
            block_indexing: true,
            ..Default::default()
        }];

        let expected_devices = vec![
            DeviceConfiguration {
                device_id: device1(),
                name: "node one".into(),
                addresses: vec!["tcp://a".into()],
                compression: COMPRESSION_METADATA,
                allowed_networks: vec![],
                ignored_folders: vec![],
                ..Default::default()
            },
            DeviceConfiguration {
                device_id: device4(),
                name: "node two".into(),
                addresses: vec!["tcp://b".into()],
                compression: COMPRESSION_METADATA,
                allowed_networks: vec![],
                ignored_folders: vec![],
                ..Default::default()
            },
        ];
        let expected_device_ids = vec![device1(), device4()];

        assert_eq!(cfg.version, CURRENT_VERSION, "{i}: Incorrect version");
        assert_eq!(expected_folders, cfg.folders, "{i}: Incorrect Folders");
        assert_eq!(expected_devices, cfg.devices, "{i}: Incorrect Devices");
        assert_eq!(
            expected_device_ids,
            cfg.folders[0].device_ids(),
            "{i}: Incorrect DeviceIDs"
        );
    }
}

#[test]
fn test_no_listen_addresses() {
    let cfg = copy_and_load(test_fs(), "nolistenaddress.xml", device1()).unwrap();

    let expected = vec![String::new()];
    let actual = cfg.options().raw_listen_addresses;
    assert_eq!(expected, actual, "Unexpected RawListenAddresses");
}

#[test]
fn test_overridden_values() {
    let mut expected = OptionsConfiguration {
        raw_listen_addresses: vec!["tcp://:23000".into()],
        raw_global_ann_servers: vec!["udp4://syncthing.nym.se:22026".into()],
        global_ann_enabled: false,
        local_ann_enabled: false,
        local_ann_port: 42123,
        local_ann_mc_addr: "quux:3232".into(),
        max_send_kbps: 1234,
        max_recv_kbps: 2341,
        reconnect_interval_s: 6000,
        relays_enabled: false,
        relay_reconnect_interval_m: 20,
        start_browser: false,
        nat_enabled: false,
        nat_lease_m: 90,
        nat_renewal_m: 15,
        nat_timeout_s: 15,
        auto_upgrade_interval_h: 24,
        keep_temporaries_h: 48,
        progress_update_interval_s: 10,
        limit_bandwidth_in_lan: true,
        min_home_disk_free: Size {
            value: 5.2,
            unit: "%".into(),
        },
        ur_seen: 8,
        ur_accepted: 4,
        ur_url: "https://localhost/newdata".into(),
        ur_initial_delay_s: 800,
        releases_url: "https://localhost/releases".into(),
        always_local_nets: vec![],
        overwrite_remote_dev_names: true,
        temp_index_min_blocks: 100,
        unacked_notification_ids: vec!["asdfasdf".into()],
        set_low_priority: false,
        cr_url: "https://localhost/newcrash".into(),
        cr_enabled: false,
        stun_keepalive_start_s: 9000,
        stun_keepalive_min_s: 900,
        raw_stun_servers: vec!["foo".into()],
        feature_flags: vec!["feature".into()],
        audit_enabled: true,
        audit_file: "nggyu".into(),
        connection_priority_tcp_lan: 40,
        connection_priority_quic_lan: 45,
        connection_priority_tcp_wan: 50,
        connection_priority_quic_wan: 55,
        connection_priority_relay: 9000,
        ..Default::default()
    };
    let expected_path = "/media/syncthing";

    // Go unsets STNOUPGRADE first; nothing in this package reads it, and
    // changing the environment while other tests run is not sound in Rust.
    let cfg = copy_and_load(test_fs(), "overridenvalues.xml", device1()).unwrap();

    assert!(
        !cfg.options().ur_unique_id.is_empty(),
        "expected usage reporting unique ID to be set since usage reporting is enabled"
    );
    expected.ur_unique_id = cfg.options().ur_unique_id; // it's random

    assert_eq!(expected, cfg.options(), "Overridden config differs");

    let path = cfg.default_folder().path;
    assert_eq!(
        path, expected_path,
        "Default folder path is {path}, expected {expected_path}"
    );
}

fn devices_with(entries: Vec<DeviceConfiguration>) -> HashMap<DeviceID, DeviceConfiguration> {
    entries.into_iter().map(|d| (d.device_id, d)).collect()
}

#[test]
fn test_device_addresses_dynamic() {
    let name = hostname().unwrap_or_default();
    let expected = devices_with(vec![
        DeviceConfiguration {
            device_id: device1(),
            addresses: vec!["dynamic".into()],
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device2(),
            addresses: vec!["dynamic".into()],
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device3(),
            addresses: vec!["dynamic".into()],
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device4(),
            name, // Set when auto created
            addresses: vec!["dynamic".into()],
            compression: COMPRESSION_METADATA,
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
    ]);

    let cfg = copy_and_load(test_fs(), "deviceaddressesdynamic.xml", device4()).unwrap();

    let actual = cfg.devices();
    assert_eq!(expected, actual, "Devices differ");
}

#[test]
fn test_device_compression() {
    let name = hostname().unwrap_or_default();
    let expected = devices_with(vec![
        DeviceConfiguration {
            device_id: device1(),
            addresses: vec!["dynamic".into()],
            compression: COMPRESSION_METADATA,
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device2(),
            addresses: vec!["dynamic".into()],
            compression: COMPRESSION_METADATA,
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device3(),
            addresses: vec!["dynamic".into()],
            compression: COMPRESSION_NEVER,
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device4(),
            name, // Set when auto created
            addresses: vec!["dynamic".into()],
            compression: COMPRESSION_METADATA,
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
    ]);

    let cfg = copy_and_load(test_fs(), "devicecompression.xml", device4()).unwrap();

    let actual = cfg.devices();
    assert_eq!(expected, actual, "Devices differ");
}

#[test]
fn test_device_addresses_static() {
    let name = hostname().unwrap_or_default();
    let expected = devices_with(vec![
        DeviceConfiguration {
            device_id: device1(),
            addresses: vec!["tcp://192.0.2.1".into(), "tcp://192.0.2.2".into()],
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device2(),
            addresses: vec![
                "tcp://192.0.2.3:6070".into(),
                "tcp://[2001:db8::42]:4242".into(),
            ],
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device3(),
            addresses: vec![
                "tcp://[2001:db8::44]:4444".into(),
                "tcp://192.0.2.4:6090".into(),
            ],
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
        DeviceConfiguration {
            device_id: device4(),
            name, // Set when auto created
            addresses: vec!["dynamic".into()],
            compression: COMPRESSION_METADATA,
            allowed_networks: vec![],
            ignored_folders: vec![],
            ..Default::default()
        },
    ]);

    let cfg = copy_and_load(test_fs(), "deviceaddressesstatic.xml", device4()).unwrap();

    let actual = cfg.devices();
    assert_eq!(expected, actual, "Devices differ");
}

#[test]
fn test_versioning_config() {
    let cfg = copy_and_load(test_fs(), "versioningconfig.xml", device4()).unwrap();

    let vc = cfg.folders()["test"].versioning.clone();
    assert_eq!(vc.r#type, "simple", "vc.Type {:?} != \"simple\"", vc.r#type);
    assert_eq!(
        vc.params.len(),
        2,
        "len(vc.Params) {} != 2",
        vc.params.len()
    );

    let expected: BTreeMap<String, String> = [("foo", "bar"), ("baz", "quux")]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    assert_eq!(expected, vc.params, "vc.Params differ");
}

#[test]
fn test_issue1262() {
    if !build::IS_WINDOWS {
        // path gets converted to absolute as part of the filesystem initialization on linux
        return;
    }

    let cfg = copy_and_load(test_fs(), "issue-1262.xml", device4()).unwrap();

    let actual = cfg.folders()["test"].filesystem(&[]).uri();
    let expected = r"e:\";

    assert_eq!(actual, expected);
}

#[test]
fn test_issue1750() {
    let cfg = copy_and_load(test_fs(), "issue-1750.xml", device4()).unwrap();

    assert_eq!(cfg.options().raw_listen_addresses[0], "tcp://:23000");
    assert_eq!(cfg.options().raw_listen_addresses[1], "tcp://:23001");
    assert_eq!(
        cfg.options().raw_global_ann_servers[0],
        "udp4://syncthing.nym.se:22026"
    );
    assert_eq!(
        cfg.options().raw_global_ann_servers[1],
        "udp4://syncthing.nym.se:22027"
    );
}

#[test]
fn test_folder_path() {
    let folder = FolderConfiguration {
        filesystem_type: FILESYSTEM_TYPE_BASIC,
        path: "~/tmp".into(),
        ..Default::default()
    };

    let real_path = folder.filesystem(&[]).uri();
    assert!(
        go::filepath::is_abs(&real_path),
        "{real_path} should be absolute"
    );
    assert!(!real_path.contains('~'), "{real_path} should not contain ~");
}

#[test]
fn test_folder_check_path() {
    let tmp_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        &(rand::string(16) + "?nostfolder=true"),
        &[],
    );
    let _ = tmp_fs.mkdir_all(
        &go::filepath::join(&["dir", ".stfolder"]),
        fs::FileMode(0o777),
    );

    let testcases: [(&str, Option<Error>); 3] = [
        (".", Some(ERR_MARKER_MISSING.clone())),
        ("does not exist", Some(ERR_PATH_MISSING.clone())),
        ("dir", None),
    ];

    for (path, want) in testcases {
        let cfg = FolderConfiguration {
            filesystem_type: FILESYSTEM_TYPE_FAKE,
            marker_name: DEFAULT_MARKER_NAME.into(),
            ..Default::default()
        };

        let err = cfg.check_filesystem_path(&*tmp_fs, path).err();
        assert_eq!(
            want, err,
            "unexpected error in case; path: [{path}] err [{err:?}] expected err [{want:?}]"
        );
    }
}

#[test]
fn test_new_save_load() {
    let path = "temp.xml";
    let _ = std::fs::remove_file(path);
    go::defer!(let _ = std::fs::remove_file(path));

    let exists = |path: &str| std::fs::metadata(path).is_ok();

    let int_cfg = new(device1());
    let cfg = wrap_test(path, int_cfg, device1());

    assert!(!exists(path), "{path} exists");

    cfg.save().unwrap();
    assert!(exists(path), "{path} does not exist");

    let cfg2 = load_test_wrapper(path, device1()).unwrap();

    assert_eq!(cfg.raw_copy(), cfg2.raw_copy(), "Configs are not equal");
}

#[test]
fn test_windows_line_endings() {
    if !build::IS_WINDOWS {
        // Windows specific
        return;
    }

    let dir = std::env::temp_dir().join(format!("config-test-{}", rand::string(8)));
    std::fs::create_dir_all(&dir).unwrap();

    let path = dir.join("config.xml").to_string_lossy().into_owned();
    let _ = std::fs::remove_file(&path);

    let int_cfg = new(device1());
    let cfg = wrap_test(&path, int_cfg, device1());

    cfg.save().unwrap();

    let bs = std::fs::read(&path).unwrap();

    let unix_line_endings = bs.iter().filter(|&&b| b == b'\n').count();
    let windows_line_endings = bs.windows(2).filter(|w| w == b"\r\n").count();
    assert!(
        unix_line_endings != 0 && windows_line_endings == unix_line_endings,
        "expected there to be a non-zero number of Windows line endings"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_prepare() {
    // Go checks that the nil Folders, Devices and RawListenAddresses become
    // non-nil. Rust's Vecs are never nil: what is observable is that the
    // own device and the default listen address get filled in.
    let mut cfg = Configuration::default();

    assert!(cfg.devices.is_empty() && cfg.options.raw_listen_addresses.is_empty());

    cfg.prepare(device1()).unwrap();

    assert!(!cfg.devices.is_empty() && !cfg.options.raw_listen_addresses.is_empty());
}

#[test]
fn test_copy() {
    let wrapper = copy_and_load(test_fs(), "example.xml", device1()).unwrap();
    let mut cfg = wrapper.raw_copy();

    let bs_orig = serde_json::to_vec_pretty(&cfg).unwrap();

    let copy = cfg.copy();

    cfg.devices[0].addresses[0] = "wrong".into();
    let mut id = [0u8; 32];
    id[..4].copy_from_slice(&[0, 1, 2, 3]);
    cfg.folders[0].devices[0].device_id = DeviceID(id);
    cfg.options.raw_listen_addresses[0] = "wrong".into();
    cfg.gui.api_key = "wrong".into();

    let bs_changed = serde_json::to_vec_pretty(&cfg).unwrap();

    let bs_copy = serde_json::to_vec_pretty(&copy).unwrap();

    assert_ne!(bs_orig, bs_changed, "Config should have changed");
    assert_eq!(bs_orig, bs_copy, "Copy should be unchanged");
}

#[test]
fn test_pull_order() {
    let wrapper = copy_and_load(test_fs(), "pullorder.xml", device1()).unwrap();
    let folders = wrapper.folders();

    let expected = [
        ("f1", PULL_ORDER_RANDOM),         // empty value, default
        ("f2", PULL_ORDER_RANDOM),         // explicit
        ("f3", PULL_ORDER_ALPHABETIC),     // explicit
        ("f4", PULL_ORDER_RANDOM),         // unknown value, default
        ("f5", PULL_ORDER_SMALLEST_FIRST), // explicit
        ("f6", PULL_ORDER_LARGEST_FIRST),  // explicit
        ("f7", PULL_ORDER_OLDEST_FIRST),   // explicit
        ("f8", PULL_ORDER_NEWEST_FIRST),   // explicit
    ];

    // Verify values are deserialized correctly

    for (name, order) in expected {
        let actual = folders[name].order;
        assert_eq!(
            actual, order,
            "Incorrect pull order for {name:?}: {actual} != {order}"
        );
    }

    // Serialize and deserialize again to verify it survives the transformation

    let mut buf = Vec::new();
    let cfg = wrapper.raw_copy();
    cfg.write_xml(&mut buf).unwrap();

    println!("{}", String::from_utf8_lossy(&buf));

    let (cfg, _) = read_xml(&buf[..], device1()).unwrap();
    let wrapper2 = wrap_test(&wrapper.config_path(), cfg, device1());
    let folders = wrapper2.folders();

    for (name, order) in expected {
        let actual = folders[name].order;
        assert_eq!(
            actual, order,
            "Incorrect pull order for {name:?}: {actual} != {order}"
        );
    }
}

#[test]
fn test_large_rescan_interval() {
    let wrapper = copy_and_load(test_fs(), "largeinterval.xml", device1()).unwrap();

    assert_eq!(
        wrapper.folders()["l1"].rescan_interval_s,
        MAX_RESCAN_INTERVAL_S,
        "too large rescan interval should be maxed out"
    );
    assert_eq!(
        wrapper.folders()["l2"].rescan_interval_s,
        0,
        "negative rescan interval should become zero"
    );
}

#[test]
fn test_gui_config_url() {
    let testcases = [
        ("192.0.2.42:8080", "http://192.0.2.42:8080/"),
        (":8080", "http://127.0.0.1:8080/"),
        ("0.0.0.0:8080", "http://127.0.0.1:8080/"),
        ("127.0.0.1:8080", "http://127.0.0.1:8080/"),
        ("127.0.0.2:8080", "http://127.0.0.2:8080/"),
        ("[::]:8080", "http://[::1]:8080/"),
        ("[2001::42]:8080", "http://[2001::42]:8080/"),
    ];

    for (addr, want) in testcases {
        let c = GUIConfiguration {
            raw_address: addr.into(),
            ..Default::default()
        };
        let u = c.url();
        assert_eq!(u, want, "Incorrect URL {u} != {want} for addr {addr}");
    }
}

#[test]
fn test_gui_session_cookie_path_prepare() {
    let cases = [
        ("empty stays empty", "", ""),
        ("already rooted", " /gui ", "/gui"),
        ("needs slash", "gui", "/gui"),
    ];

    for (name, r#in, out) in cases {
        let mut c = GUIConfiguration {
            session_cookie_path: r#in.into(),
            ..Default::default()
        };
        c.prepare();
        assert_eq!(
            c.session_cookie_path, out,
            "{name}: unexpected path {:?} != {out:?}",
            c.session_cookie_path
        );
    }
}

#[test]
fn test_gui_password_hash() {
    let mut c = GUIConfiguration::default();

    // Setting a plaintext password should work
    let test_pass = "pass";
    c.set_password(test_pass).unwrap();
    assert_ne!(
        c.password, test_pass,
        "Password hashing resulted in plaintext"
    );

    if let Err(err) = c.compare_hashed_password(test_pass) {
        panic!("No match on same password: {err}");
    }

    let fail_pass = "different";
    assert!(
        c.compare_hashed_password(fail_pass).is_err(),
        "Match on different password"
    );

    // Setting a bcrypt hash directly should also work
    let hash = bcrypt_generate_from_password(b"test", 4).unwrap();
    let _ = c.set_password(&hash);
    if let Err(err) = c.compare_hashed_password("test") {
        panic!("No match on hashed password: {err}");
    }
}

#[test]
fn test_duplicate_devices() {
    // Duplicate devices should be removed

    let wrapper = copy_and_load(test_fs(), "dupdevices.xml", device1()).unwrap();

    let l = wrapper.raw_copy().devices.len();
    assert_eq!(l, 3, "Incorrect number of devices, {l} != 3");

    let f = &wrapper.folders()["f2"];
    let l = f.devices.len();
    assert_eq!(l, 2, "Incorrect number of folder devices, {l} != 2");
}

#[test]
fn test_duplicate_folders() {
    // Duplicate folders are a loading error

    let err = copy_and_load(test_fs(), "dupfolders.xml", device1()).err();
    assert!(
        err.as_ref().is_some_and(|err| err
            .to_string()
            .contains(&ERR_FOLDER_ID_DUPLICATE.to_string())),
        "Expected error to mention \"duplicate folder ID\": {err:?}"
    );
}

#[test]
fn test_empty_folder_paths() {
    // Empty folder paths are not allowed at the loading stage, and should not
    // get messed up by the prepare steps (e.g., become the current dir or
    // get a slash added so that it becomes the root directory or similar).

    let err = copy_and_load(test_fs(), "nopath.xml", device1()).err();
    assert!(
        err.as_ref()
            .is_some_and(|err| err.to_string().contains(&ERR_FOLDER_PATH_EMPTY.to_string())),
        "Expected error due to empty folder path, got {err:?}"
    );
}

#[test]
fn test_v14_listen_addresses_migration() {
    let s = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let tcs: Vec<[Vec<String>; 3]> = vec![
        // Default listen plus default relays is now "default"
        [
            s(&["tcp://0.0.0.0:22000"]),
            s(&["dynamic+https://relays.syncthing.net/endpoint"]),
            s(&["default"]),
        ],
        // Default listen address without any relay addresses gets converted
        // to just the listen address. It's easier this way, and frankly the
        // user has gone to some trouble to get the empty string in the
        // config to start with...
        [
            s(&["tcp://0.0.0.0:22000"]), // old listen addrs
            s(&[""]),                    // old relay addrs
            s(&["tcp://0.0.0.0:22000"]), // new listen addrs
        ],
        // Default listen plus non-default relays gets copied verbatim
        [
            s(&["tcp://0.0.0.0:22000"]),
            s(&["dynamic+https://other.example.com"]),
            s(&["tcp://0.0.0.0:22000", "dynamic+https://other.example.com"]),
        ],
        // Non-default listen plus default relays gets copied verbatim
        [
            s(&["tcp://1.2.3.4:22000"]),
            s(&["dynamic+https://relays.syncthing.net/endpoint"]),
            s(&[
                "tcp://1.2.3.4:22000",
                "dynamic+https://relays.syncthing.net/endpoint",
            ]),
        ],
        // Default stuff gets sucked into "default", the rest gets copied
        [
            s(&["tcp://0.0.0.0:22000", "tcp://1.2.3.4:22000"]),
            s(&[
                "dynamic+https://relays.syncthing.net/endpoint",
                "relay://other.example.com",
            ]),
            s(&[
                "default",
                "tcp://1.2.3.4:22000",
                "relay://other.example.com",
            ]),
        ],
    ];

    let m = Migration::new(14, Some(migrate_to_config_v14));

    for [listen, relays, mut want] in tcs {
        let mut cfg = Configuration {
            version: 13,
            options: OptionsConfiguration {
                raw_listen_addresses: listen,
                deprecated_relay_servers: relays,
                ..Default::default()
            },
            ..Default::default()
        };
        m.apply(&mut cfg);
        assert_eq!(cfg.version, 14, "Configuration was not converted");

        want.sort();
        assert_eq!(
            cfg.options.raw_listen_addresses, want,
            "Migration error; actual {:?} != expected {want:?}",
            cfg.options.raw_listen_addresses
        );
    }
}

#[test]
fn test_ignored_devices() {
    // Verify that ignored devices that are also present in the
    // configuration are not in fact ignored.

    let wrapper = copy_and_load(test_fs(), "ignoreddevices.xml", device1()).unwrap();

    assert!(
        !wrapper.ignored_device(device1()),
        "Device {} should not be ignored",
        device1()
    );
    assert!(
        wrapper.ignored_device(device3()),
        "Device {} should be ignored",
        device3()
    );
}

#[test]
fn test_ignored_folders() {
    // Verify that ignored folder that are also present in the
    // configuration are not in fact ignored.
    // Also, verify that folders that are shared with a device are not ignored.

    let wrapper = copy_and_load(test_fs(), "ignoredfolders.xml", device1()).unwrap();

    assert!(
        !wrapper.ignored_folder(device2(), "folder1"),
        "Device {} should not be ignored",
        device2()
    );
    assert!(
        wrapper.ignored_folder(device3(), "folder1"),
        "Device {} should be ignored",
        device3()
    );
    // Should be removed, hence not ignored.
    assert!(
        !wrapper.ignored_folder(device4(), "folder1"),
        "Device {} should not be ignored",
        device4()
    );

    assert!(
        wrapper.ignored_folder(device2(), "folder2"),
        "Device {} should not be ignored",
        device2()
    );
    assert!(
        wrapper.ignored_folder(device3(), "folder2"),
        "Device {} should be ignored",
        device3()
    );

    // 2 for folder2, 1 for folder1, as non-existing device and device the folder is shared with is removed.
    let mut expected_ignored_folders: i64 = 3;
    for dev in wrapper.devices().values() {
        expected_ignored_folders -= dev.ignored_folders.len() as i64;
    }
    assert_eq!(
        expected_ignored_folders, 0,
        "Left with {expected_ignored_folders} ignored folders"
    );
}

#[test]
fn test_get_device() {
    // Verify that the Device() call does the right thing

    let wrapper = copy_and_load(test_fs(), "ignoreddevices.xml", device1()).unwrap();

    // device1 is mentioned in the config

    let device = wrapper.device(device1());
    let device = device.unwrap_or_else(|| panic!("{} should exist", device1()));
    assert_eq!(
        device.device_id,
        device1(),
        "Should have returned {} not {}",
        device1(),
        device.device_id
    );

    // device3 is not

    let device = wrapper.device(device3());
    assert!(device.is_none(), "{} should not exist", device3());
}

#[test]
#[ignore = "to fix: test hangs"]
fn test_shares_removed_on_device_removal() {
    let wrapper = copy_and_load(test_fs(), "example.xml", device1()).unwrap();

    let mut raw = wrapper.raw_copy();
    raw.devices.pop();

    assert!(
        raw.folders[0].devices.len() > raw.devices.len(),
        "Should have less devices"
    );

    crate::commit_test::replace(&**wrapper, raw);

    let raw = wrapper.raw_copy();
    assert!(
        raw.folders[0].devices.len() <= raw.devices.len(),
        "Unexpected extra device"
    );
}

#[test]
fn test_issue4219() {
    // Adding a folder that was previously ignored should make it unignored.

    let r = br#"{
		"devices": [
			{
				"deviceID": "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY",
				"ignoredFolders": [
					{
						"id": "t1"
					},
					{
						"id": "abcd123"
					}
				]
			},
			{
				"deviceID": "LGFPDIT-7SKNNJL-VJZA4FC-7QNCRKA-CE753K7-2BW5QDK-2FOZ7FR-FEP57QJ",
				"ignoredFolders": [
					{
						"id": "t1"
					},
					{
						"id": "abcd123"
					}
				]
			}
		],
		"folders": [
			{
				"id": "abcd123",
				"path": "testdata",
				"devices":[
					{"deviceID": "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY"}
				]
			}
		],
		"remoteIgnoredDevices": [
			{
				"deviceID": "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY"
			}
		]
	}"#;

    let my_id = protocol::LOCAL_DEVICE_ID;
    let cfg = read_json(&r[..], my_id).unwrap();

    assert_eq!(
        cfg.ignored_devices.len(),
        0, // 1 gets removed
        "There should be zero ignored devices, not {}",
        cfg.ignored_devices.len()
    );

    let ignored_folders: usize = cfg
        .devices
        .iter()
        .map(|dev| dev.ignored_folders.len())
        .sum();

    assert_eq!(
        ignored_folders, 3,
        "There should be three ignored folders, not {ignored_folders}"
    ); // 1 gets removed

    let w = wrap_test("/tmp/cfg", cfg, my_id);
    assert!(
        w.ignored_folder(device2(), "t1"),
        "Folder device2 t1 should be ignored"
    );
    assert!(
        w.ignored_folder(device3(), "t1"),
        "Folder device3 t1 should be ignored"
    );
    assert!(
        !w.ignored_folder(device2(), "abcd123"),
        "Folder device2 abcd123 should not be ignored"
    );
    assert!(
        w.ignored_folder(device3(), "abcd123"),
        "Folder device3 abcd123 should be ignored"
    );
}

#[test]
fn test_invalid_device_id_rejected() {
    // This test verifies that we properly reject invalid device IDs when
    // deserializing a JSON config.

    let cases = [
        // a genuine device ID
        (
            "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY",
            true,
        ),
        // incorrect check digit
        (
            "GYRZZQB-IRNPV4A-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY",
            false,
        ),
        // missing digit
        (
            "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VA",
            false,
        ),
        // clearly broken
        ("invalid", false),
        // accepted as the empty device ID for historical reasons...
        ("", true),
    ];

    for (id, ok) in cases {
        let mut cfg = default_config_as_map();

        // Change the device ID of the first device to "invalid". Fast and loose
        // with the type assertions as we know what the JSON decoder returns.
        cfg["devices"][0]["deviceID"] = Value::String(id.into());

        let invalid_json = serde_json::to_vec(&cfg).unwrap();

        let res = read_json(&invalid_json[..], device1());
        if ok {
            assert!(
                res.is_ok(),
                "unexpected error for device ID {id:?}: {:?}",
                res.err()
            );
        } else {
            assert!(res.is_err(), "device ID {id:?}, expected error but got nil");
        }
    }
}

#[test]
fn test_invalid_folder_id_rejected() {
    // This test verifies that we properly reject invalid folder IDs when
    // deserializing a JSON config.

    let cases = [
        // a reasonable folder ID
        ("foo", true),
        // empty is not OK
        ("", false),
    ];

    for (id, ok) in cases {
        let mut cfg = default_config_as_map();

        // Change the folder ID of the first folder to the empty string.
        // Fast and loose with the type assertions as we know what the JSON
        // decoder returns.
        cfg["folders"][0]["id"] = Value::String(id.into());

        let invalid_json = serde_json::to_vec(&cfg).unwrap();

        let res = read_json(&invalid_json[..], device1());
        if ok {
            assert!(
                res.is_ok(),
                "unexpected error for folder ID {id:?}: {:?}",
                res.err()
            );
        } else {
            assert!(res.is_err(), "folder ID {id:?}, expected error but got nil");
        }
    }
}

#[test]
fn test_filter_url_scheme_prefix() {
    let s = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let cases = [
        (s(&[]), "kcp", s(&[])),
        (s(&["tcp://foo"]), "kcp", s(&["tcp://foo"])),
        (s(&["kcp://foo"]), "kcp", s(&[])),
        (s(&["tcp6://foo", "kcp6://foo"]), "kcp", s(&["tcp6://foo"])),
        (s(&["kcp6://foo", "tcp6://foo"]), "kcp", s(&["tcp6://foo"])),
        (
            s(&[
                "tcp://foo",
                "tcp4://foo",
                "kcp://foo",
                "kcp4://foo",
                "banana://foo",
                "banana4://foo",
                "banananas!",
            ]),
            "kcp",
            s(&[
                "tcp://foo",
                "tcp4://foo",
                "banana://foo",
                "banana4://foo",
                "banananas!",
            ]),
        ),
    ];

    for (before, prefix, after) in cases {
        let res = filter_url_scheme_prefix(before, prefix);
        assert_eq!(
            res, after,
            "filterURLSchemePrefix => {res:?}, expected {after:?}"
        );
    }
}

#[test]
fn test_device_config_observed_not_nil() {
    // Go checks that IgnoredFolders is non-nil after prepare; a Rust Vec
    // always is, so this only checks that preparing such a device works.
    let mut cfg = Configuration {
        devices: vec![DeviceConfiguration::default()],
        ..Default::default()
    };

    cfg.prepare(device1()).unwrap();

    for dev in &cfg.devices {
        assert!(dev.ignored_folders.is_empty(), "Ignored folders nil");
    }
}

#[test]
fn test_remove_device_with_empty_id() {
    let mut cfg = Configuration {
        devices: vec![DeviceConfiguration {
            name: "foo".into(),
            ..Default::default()
        }],
        folders: vec![FolderConfiguration {
            id: "foo".into(),
            path: "testdata".into(),
            devices: vec![FolderDeviceConfiguration::default()],
            ..Default::default()
        }],
        ..Default::default()
    };

    cfg.prepare(device1()).unwrap();

    assert_eq!(cfg.devices.len(), 1, "Expected one device");
    assert_eq!(
        cfg.devices[0].device_id,
        device1(),
        "Expected device with empty ID to be removed from config: {:?}",
        cfg.devices
    );
    assert_eq!(
        cfg.folders[0].devices.len(),
        1,
        "Expected one device in folder"
    );
    assert_eq!(
        cfg.folders[0].devices[0].device_id,
        device1(),
        "Expected device with empty ID to be removed from folder"
    );
}

#[test]
fn test_max_concurrent_folders() {
    let gomaxprocs = std::thread::available_parallelism().unwrap().get() as i64;
    let cases = [(-42, 0), (-1, 0), (0, gomaxprocs), (1, 1), (42, 42)];

    for (input, output) in cases {
        let opts = OptionsConfiguration {
            raw_max_folder_concurrency: input,
            ..Default::default()
        };
        let res = opts.max_folder_concurrency();
        assert_eq!(
            res, output,
            "Wrong MaxFolderConcurrency, {input} => {res}, expected {output}"
        );
    }
}

fn adjust_device_configuration(cfg: &mut DeviceConfiguration, id: DeviceID, name: &str) {
    cfg.device_id = id;
    cfg.name = name.into();
}

fn adjust_folder_configuration(
    cfg: &mut FolderConfiguration,
    id: &str,
    label: &str,
    fs_type: fs::FilesystemType,
    path: &str,
) {
    cfg.id = id.into();
    cfg.label = label.into();
    cfg.filesystem_type = FilesystemType::from(fs_type);
    cfg.path = path.into();
}

/// defaultConfigAsMap returns a valid default config as a JSON-decoded
/// map[string]interface{}. This is useful to override random elements and
/// re-encode into JSON.
fn default_config_as_map() -> Value {
    let mut cfg = new(device1());
    let mut dev = cfg.defaults.device.copy();
    adjust_device_configuration(&mut dev, device2(), "name");
    cfg.devices.push(dev);
    let mut folder = cfg.defaults.folder.copy();
    adjust_folder_configuration(
        &mut folder,
        "default",
        "default",
        fs::FILESYSTEM_TYPE_BASIC,
        "/tmp",
    );
    cfg.folders.push(folder);
    // can't happen
    let bs = serde_json::to_vec(&cfg).unwrap();
    serde_json::from_slice(&bs).unwrap()
}

fn copy_to_tmp(fs: &dyn fs::Filesystem, path: &str) -> Result<String, Error> {
    let orig = fs.open(path)?;
    go::defer!(let _ = orig.close());
    let temp = fs.create(&format!("syncthing-configTest-{}", rand::string(6)))?;
    go::defer!(let _ = temp.close());

    std::io::copy(&mut &*orig, &mut &*temp)?;
    Ok(temp.name())
}

/// Go returns the wrapper and a cleanup function; here dropping the wrapper
/// cleans up.
fn copy_and_load(
    fs: &'static dyn fs::Filesystem,
    path: &str,
    my_id: DeviceID,
) -> Result<TestWrapper, Error> {
    let temp = copy_to_tmp(fs, path)?;
    let mut wrapper = load_test(fs, &temp, my_id)?;
    wrapper.temp = Some((fs, temp));
    Ok(wrapper)
}

fn load_test(fs: &dyn fs::Filesystem, path: &str, my_id: DeviceID) -> Result<TestWrapper, Error> {
    let (cfg, _) = load_wrap_test(fs, path, my_id, events::NOOP_LOGGER.clone())?;

    Ok(start_wrapper(cfg))
}

fn load_wrap_test(
    fs: &dyn fs::Filesystem,
    path: &str,
    my_id: DeviceID,
    ev_logger: Arc<dyn events::Logger>,
) -> Result<(Arc<dyn Wrapper>, i64), Error> {
    let fd = fs.open(path)?;
    go::defer!(let _ = fd.close());

    let (cfg, original_version) = read_xml(&*fd, my_id)?;

    Ok((
        wrap(
            &go::filepath::join(&[test_fs().uri().as_str(), path]),
            cfg,
            my_id,
            ev_logger,
            None,
        ),
        original_version,
    ))
}

/// Go's `load` test helper.
fn load_test_wrapper(path: &str, my_id: DeviceID) -> Result<TestWrapper, Error> {
    let (cfg, _) = load(path, my_id, events::NOOP_LOGGER.clone())?;
    Ok(start_wrapper(cfg))
}

/// Go's `wrap` test helper.
pub(crate) fn wrap_test(path: &str, cfg: Configuration, my_id: DeviceID) -> TestWrapper {
    let wrapper = wrap(path, cfg, my_id, events::NOOP_LOGGER.clone(), None);
    start_wrapper(wrapper)
}

/// Go's `testWrapper`: a served Wrapper. Dropping it stops the service
/// (and removes the copied file `copyAndLoad` made).
pub(crate) struct TestWrapper {
    wrapper: Arc<dyn Wrapper>,
    cancel: CancelFunc,
    done: Receiver<()>,
    temp: Option<(&'static dyn fs::Filesystem, String)>,
}

impl Deref for TestWrapper {
    type Target = Arc<dyn Wrapper>;
    fn deref(&self) -> &Arc<dyn Wrapper> {
        &self.wrapper
    }
}

impl TestWrapper {
    fn stop(&self) {
        self.cancel.cancel();
        let _ = self.done.recv();
    }
}

impl Drop for TestWrapper {
    fn drop(&mut self) {
        if let Some((fs, temp)) = &self.temp {
            let _ = fs.remove(temp);
        }
        self.stop();
    }
}

fn start_wrapper(wrapper: Arc<dyn Wrapper>) -> TestWrapper {
    let (done_tx, done) = bounded::<()>(0);
    let (ctx, cancel) = context::with_cancel(&context::background());
    let w = wrapper.clone();
    std::thread::Builder::new()
        .name("config wrapper".into())
        .spawn(move || {
            let _ = w.serve(ctx);
            drop(done_tx);
        })
        .expect("spawning a thread");
    TestWrapper {
        wrapper,
        cancel,
        done,
        temp: None,
    }
}

#[test]
fn test_internal_versioning_configuration() {
    // Verify that the versioning configuration XML serializes to something
    // reasonable.

    let mut cfg = new(device1());
    let mut folder = cfg.defaults.folder.copy();
    adjust_folder_configuration(
        &mut folder,
        "default",
        "default",
        fs::FILESYSTEM_TYPE_BASIC,
        "/tmp",
    );
    cfg.folders.push(folder);
    cfg.folders[0].versioning = VersioningConfiguration {
        r#type: "foo".into(),
        params: [("bar".to_string(), "baz".to_string())]
            .into_iter()
            .collect(),
        cleanup_interval_s: 42,
        ..Default::default()
    };

    // These things should all be present in the serialized version.
    let expected = [
        r#"<versioning type="foo">"#,
        r#"<param key="bar" val="baz""#,
        r#"<cleanupIntervalS>42<"#,
        r#"</versioning>"#,
    ];

    // Go's xml.MarshalIndent(cfg, "", "  "): the element is named after the type.
    let bs = crate::encoding::marshal_indent(&cfg, "Configuration", "", "  ");

    for exp in expected {
        assert!(
            bs.contains(exp),
            "bad serializion of versioning parameters\n{bs}"
        );
    }
}

#[test]
fn test_receive_encrypted_folder_fixed() {
    let mut cfg = Configuration {
        folders: vec![FolderConfiguration {
            id: "foo".into(),
            path: "testdata".into(),
            r#type: FOLDER_TYPE_RECEIVE_ENCRYPTED,
            ignore_perms: false,
            ..Default::default()
        }],
        ..Default::default()
    };

    cfg.prepare(device1()).unwrap();

    assert_eq!(cfg.folders.len(), 1, "Expected one folder");
    let f = &cfg.folders[0];
    assert!(f.ignore_perms, "IgnorePerms should be true");
}

#[test]
fn test_xattr_filter() {
    let e = |m: &str, permit: bool| XattrFilterEntry {
        r#match: m.into(),
        permit,
    };
    let s = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let cases = [
        (s(&[]), vec![], s(&[])),
        (s(&["foo", "bar", "baz"]), vec![], s(&["foo", "bar", "baz"])),
        (
            s(&["foo", "bar", "baz"]),
            vec![e("b*", true)],
            s(&["bar", "baz"]),
        ),
        (
            s(&["foo", "bar", "baz"]),
            vec![e("b*", false), e("*", true)],
            s(&["foo"]),
        ),
        (s(&["foo", "bar", "baz"]), vec![e("yoink", true)], s(&[])),
    ];

    for (r#in, filter, want) in cases {
        let f = XattrFilter {
            entries: filter.clone(),
            ..Default::default()
        };
        let out: Vec<String> = r#in.iter().filter(|s| f.permit(s)).cloned().collect();

        assert_eq!(
            out, want,
            "Filter.Apply({in:?}, {filter:?}) == {out:?}, expected {want:?}"
        );
    }
}

#[test]
fn test_untrusted_introducer() {
    let fd = std::fs::File::open(format!("{TESTDATA}/untrustedintroducer.xml")).unwrap();
    let (cfg, _) = read_xml(fd, device1()).unwrap();

    // ourselves and the remote in the config
    assert_eq!(cfg.devices.len(), 2, "Expected two devices");

    // Check that the introducer and auto-accept flags were negated
    let mut found_untrusted = DeviceID::default();
    for d in &cfg.devices {
        if d.name == "untrusted" {
            found_untrusted = d.device_id;
            assert!(d.untrusted, "untrusted device should be untrusted");
            assert!(
                !d.introducer,
                "untrusted device should not be an introducer"
            );
            assert!(
                !d.auto_accept_folders,
                "untrusted device should not auto-accept folders"
            );
        }
    }
    assert!(
        !found_untrusted.equals(&protocol::EMPTY_DEVICE_ID),
        "untrusted device not found"
    );

    // Folder A has the device added without a password, which is not permitted
    let folder_a = &cfg.folder_map()["a"];
    for dev in &folder_a.devices {
        assert_ne!(
            dev.device_id, found_untrusted,
            "untrusted device should not be in folder A"
        );
    }

    // Folder B has the device added with a password, this is just a sanity check
    let folder_b = &cfg.folder_map()["b"];
    let mut found = false;
    for dev in &folder_b.devices {
        if dev.device_id == found_untrusted {
            found = true;
            assert!(
                !dev.encryption_password.is_empty(),
                "untrusted device should have a password in folder B"
            );
        }
    }
    assert!(found, "untrusted device not found in folder B");
}

/// Verify that opening a config with myID == protocol.EmptyDeviceID doesn't add that ID to the config.
/// Done in various places where config is needed, but the device ID isn't known.
#[test]
fn test_load_empty_device_id() {
    let temp = copy_to_tmp(test_fs(), "example.xml").unwrap();
    let fd = test_fs().open(&temp).unwrap();
    go::defer!(let _ = fd.close());
    let (cfg, _) = read_xml(&*fd, protocol::EMPTY_DEVICE_ID).unwrap();
    for dev_cfg in &cfg.devices {
        assert_ne!(
            dev_cfg.device_id,
            protocol::EMPTY_DEVICE_ID,
            "Device with empty ID"
        );
    }
    for folder_cfg in &cfg.folders {
        for dev_cfg in &folder_cfg.devices {
            assert_ne!(
                dev_cfg.device_id,
                protocol::EMPTY_DEVICE_ID,
                "Device with empty ID in folder {}",
                folder_cfg.description()
            );
        }
    }
}

fn load_test_files(test_fs: &dyn fs::Filesystem) {
    let Ok(entries) = std::fs::read_dir(TESTDATA) else {
        return;
    };
    for e in entries.flatten() {
        handle_file(test_fs, &e.file_name().to_string_lossy());
    }
}

fn handle_file(test_fs: &dyn fs::Filesystem, name: &str) {
    let Ok(fd) = test_fs.create(name) else {
        return;
    };
    let origin = std::fs::read(format!("{TESTDATA}/{name}")).unwrap_or_default();
    let _ = fd.write(&origin);
    let _ = fd.close();
}

// TestCopyMatching is not converted: it tests Go's reflection helper
// copyMatchingTag, whose three uses are written out field by field.
