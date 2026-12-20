// Conversion of lib/model/model_test.go.
//
// Benchmarks are not converted (CONVERSION.md). Go's t.Error, which records
// a failure and goes on, is an assertion here: the test stops at the first
// failure.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use go::context::CancelFunc;
use go::errors::Error;
use go::sync::WaitGroup;
use parking_lot::Mutex;
use protocol::{
    BlockInfo, ClusterConfig, Connection, Counter, DeviceID, FileInfo, Hello, Index, Request,
    Vector,
};

use crate::Model as _;
use crate::fakeconns_test::{FakeConnection, add_fake_conn, new_fake_connection};
use crate::testos_test::{must, must_v};
use crate::testutils_test::{
    DEFAULTS, DEVICE1, DEVICE1_CONN, DEVICE2, DEVICE2_CONN, MY_ID, T, TestModel, add_device2,
    basic_cluster_config, cleanup_model, cleanup_model_and_remove_dir, new_config_wrapper,
    new_default_cfg_wrapper, new_test_model, replace, setup_model, setup_model_with_connection,
    write_file,
};
use crate::{TreeEntry, find_by_name, new_folder_configuration};
use protocol::Model as _;

/// Go's device1Conn as the connection the model sees.
fn device1_conn() -> Arc<dyn Connection> {
    DEVICE1_CONN.clone()
}

/// Go's device2Conn as the connection the model sees.
fn device2_conn() -> Arc<dyn Connection> {
    DEVICE2_CONN.clone()
}

/// The model as Go's Model interface, for newFakeConnection.
fn as_model(m: &TestModel) -> Arc<dyn crate::Model> {
    m.model.clone()
}

/// A fake connection as the connection the model sees.
fn as_conn(c: &Arc<FakeConnection>) -> Arc<dyn Connection> {
    c.clone()
}

fn new_state(t: &T, cfg: config::Configuration) -> (Arc<TestModel>, CancelFunc) {
    let (m, cancel, _) = new_state_with_conns(t, cfg);
    (m, cancel)
}

/// Go's newState, also handing back the fake connections it adds: Go's
/// TestIssue5063 reaches them by type-asserting m.connections, which Rust's
/// dyn Connection cannot do.
fn new_state_with_conns(
    t: &T,
    cfg: config::Configuration,
) -> (Arc<TestModel>, CancelFunc, Vec<Arc<FakeConnection>>) {
    let (wcfg, cancel) = new_config_wrapper(cfg.clone());

    let m = setup_model(t, wcfg);

    let mut conns = Vec::new();
    for dev in &cfg.devices {
        let conn = new_fake_connection(dev.device_id, as_model(&m));
        m.add_connection(as_conn(&conn), Hello::default());
        conns.push(conn);
    }

    (m, cancel, conns)
}

fn create_cluster_config(remote: DeviceID, ids: &[&str]) -> ClusterConfig {
    let mut cc = ClusterConfig {
        folders: ids
            .iter()
            .map(|id| protocol::Folder {
                id: id.to_string(),
                label: id.to_string(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    add_folder_devices_to_cluster_config(&mut cc, remote);
    cc
}

fn add_folder_devices_to_cluster_config(cc: &mut ClusterConfig, remote: DeviceID) {
    for folder in &mut cc.folders {
        folder.devices = vec![
            protocol::Device {
                id: *MY_ID,
                ..Default::default()
            },
            protocol::Device {
                id: remote,
                ..Default::default()
            },
        ];
    }
}

fn sha256(data: &[u8]) -> Vec<u8> {
    use sha2::Digest;
    sha2::Sha256::digest(data).to_vec()
}

fn request(folder: &str, name: &str, size: i64, hash: &[u8]) -> Request {
    Request {
        folder: folder.to_string(),
        name: name.to_string(),
        size,
        hash: hash.to_vec(),
        ..Default::default()
    }
}

#[test]
fn test_request() {
    let t = T::new();
    let (wrapper, fcfg) = new_default_cfg_wrapper(&t);
    let ffs = fcfg.filesystem(&[]);
    let m = setup_model(&t, wrapper);
    go::defer!(cleanup_model(&m));

    let fd = must_v(ffs.create("foo"));
    must(fd.write(b"foobar").map(|_| ()));
    let _ = fd.close();

    let _ = m.scan_folder("default");

    let foobar_hash = sha256(b"foobar");

    // Existing, shared file
    let res = must_v(m.request(&device1_conn(), request("default", "foo", 6, &foobar_hash)));
    let bs = res.data();
    assert_eq!(
        bs,
        b"foobar",
        "Incorrect data from request: {:?}",
        String::from_utf8_lossy(bs)
    );

    // Existing, nonshared file
    let res = m.request(&device2_conn(), request("default", "foo", 6, &foobar_hash));
    assert!(res.is_err(), "Unexpected nil error on insecure file read");

    // Nonexistent file
    let res = m.request(
        &device1_conn(),
        request("default", "nonexistent", 6, &foobar_hash),
    );
    assert!(res.is_err(), "Unexpected nil error on insecure file read");

    // Shared folder, but disallowed file name
    let res = m.request(
        &device1_conn(),
        request("default", "../walk.go", 6, &foobar_hash),
    );
    assert!(res.is_err(), "Unexpected nil error on insecure file read");

    // Negative size
    let res = m.request(&device1_conn(), request("default", "foo", -4, &foobar_hash));
    assert!(res.is_err(), "Unexpected nil error on insecure file read");

    // Missing hash
    let res = m.request(&device1_conn(), request("default", "foo", 6, &[]));
    assert!(res.is_err(), "Unexpected nil error on request without hash");

    // Larger block than available, with a mismatched hash
    let res = m.request(
        &device1_conn(),
        request("default", "foo", 42, b"hash necessary but not checked"),
    );
    assert!(
        res.is_err(),
        "Unexpected nil error on read past end of file"
    );
    // Larger block than available, with the matching hash of the short read
    let res = m.request(&device1_conn(), request("default", "foo", 42, &foobar_hash));
    assert!(
        res.is_ok(),
        "Unexpected error when large read should be permitted"
    );
}

pub(crate) fn gen_files(n: usize) -> Vec<FileInfo> {
    let t = go::time::now().unix();
    (0..n)
        .map(|i| FileInfo {
            name: format!("file{i}"),
            modified_s: t,
            sequence: i as i64 + 1,
            blocks: vec![BlockInfo {
                offset: 0,
                size: 100,
                hash: b"some hash bytes".to_vec(),
            }],
            version: Vector {
                counters: vec![Counter {
                    id: protocol::ShortID(42),
                    value: 1,
                }],
            },
            ..Default::default()
        })
        .collect()
}

#[test]
fn test_device_rename() {
    let t = T::new();
    let mut hello = Hello {
        client_name: "syncthing".to_string(),
        client_version: "v0.9.4".to_string(),
        ..Default::default()
    };

    let mut raw_cfg = config::new(*DEVICE1);
    raw_cfg.devices = vec![config::DeviceConfiguration {
        device_id: *DEVICE1,
        ..Default::default()
    }];
    let (cfg, cfg_cancel) = new_config_wrapper(raw_cfg);
    go::defer!(cfg_cancel.cancel());

    let m = new_test_model(&t, cfg.clone(), *MY_ID, Vec::new());

    assert!(
        cfg.devices()[&*DEVICE1].name.is_empty(),
        "Device already has a name"
    );

    let conn = new_fake_connection(*DEVICE1, as_model(&m));

    m.add_connection(as_conn(&conn), hello.clone());

    m.serve_background();
    go::defer!(cleanup_model(&m));

    assert!(
        cfg.devices()[&*DEVICE1].name.is_empty(),
        "Device already has a name"
    );

    m.closed(&as_conn(&conn), protocol::ERR_TIMEOUT.clone());
    hello.device_name = "tester".to_string();
    m.add_connection(as_conn(&conn), hello.clone());

    assert_eq!(
        cfg.devices()[&*DEVICE1].name,
        "tester",
        "Device did not get a name"
    );

    m.closed(&as_conn(&conn), protocol::ERR_TIMEOUT.clone());
    hello.device_name = "tester2".to_string();
    m.add_connection(as_conn(&conn), hello.clone());

    assert_eq!(
        cfg.devices()[&*DEVICE1].name,
        "tester",
        "Device name got overwritten"
    );

    let ffs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        &format!("{}?content=true", rand::string(32)),
        &[],
    );
    let path = "someConfigfile";

    must(save_config(&ffs, path, &cfg.raw_copy()));

    let (cfgw, _) = match load_config(&ffs, path, *MY_ID, events::NOOP_LOGGER.clone()) {
        Ok(v) => v,
        Err(err) => panic!("{}", err),
    };
    assert_eq!(
        cfgw.devices()[&*DEVICE1].name,
        "tester",
        "Device name not saved in config"
    );

    m.closed(&as_conn(&conn), protocol::ERR_TIMEOUT.clone());

    let waiter = must_v(cfg.modify(Box::new(|cfg: &mut config::Configuration| {
        cfg.options.overwrite_remote_dev_names = true;
    })));
    waiter.wait();

    hello.device_name = "tester2".to_string();
    m.add_connection(as_conn(&conn), hello);

    assert_eq!(
        cfg.devices()[&*DEVICE1].name,
        "tester2",
        "Device name not overwritten"
    );
}

/// Adjusted copy of the original function for testing purposes
fn save_config(
    ffs: &Arc<dyn fs::Filesystem>,
    path: &str,
    cfg: &config::Configuration,
) -> Result<(), Error> {
    let fd = match ffs.create(path) {
        Ok(fd) => fd,
        Err(err) => {
            crate::debug::L.debugln(&[&"Create:", &err]);
            return Err(err);
        }
    };

    let mut w = osutil::line_endings_writer(&*fd);
    if let Err(err) = cfg.write_xml(&mut w) {
        crate::debug::L.debugln(&[&"WriteXML:", &err]);
        let _ = fd.close();
        return Err(err);
    }

    if let Err(err) = fd.close() {
        crate::debug::L.debugln(&[&"Close:", &err]);
        return Err(err);
    }
    ffs.lstat(path)?;

    Ok(())
}

/// Adjusted copy of the original function for testing purposes
fn load_config(
    ffs: &Arc<dyn fs::Filesystem>,
    path: &str,
    my_id: DeviceID,
    ev_logger: Arc<dyn events::Logger>,
) -> Result<(Arc<dyn config::Wrapper>, i64), Error> {
    ffs.lstat(path)?;
    let fd = ffs.open_file(path, fs::OPT_READ_WRITE, fs::FileMode(0o666))?;
    go::defer!(let _ = fd.close());

    let (cfg, original_version) = config::read_xml(&*fd, my_id)?;

    Ok((
        config::wrap(path, cfg, my_id, ev_logger, None),
        original_version,
    ))
}

fn folder_cfg(
    id: &str,
    path: &str,
    devices: &[config::FolderDeviceConfiguration],
) -> config::FolderConfiguration {
    config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_FAKE,
        id: id.to_string(),
        path: path.to_string(),
        devices: devices.to_vec(),
        ..Default::default()
    }
}

fn fdev(id: DeviceID) -> config::FolderDeviceConfiguration {
    config::FolderDeviceConfiguration {
        device_id: id,
        ..Default::default()
    }
}

fn fdev_by(id: DeviceID, introduced_by: DeviceID) -> config::FolderDeviceConfiguration {
    config::FolderDeviceConfiguration {
        device_id: id,
        introduced_by,
        ..Default::default()
    }
}

fn fdev_enc(id: DeviceID, password: &str) -> config::FolderDeviceConfiguration {
    config::FolderDeviceConfiguration {
        device_id: id,
        encryption_password: password.to_string(),
        ..Default::default()
    }
}

fn dev(id: DeviceID) -> config::DeviceConfiguration {
    config::DeviceConfiguration {
        device_id: id,
        ..Default::default()
    }
}

fn dev_introducer(id: DeviceID, introducer: bool) -> config::DeviceConfiguration {
    config::DeviceConfiguration {
        device_id: id,
        introducer,
        ..Default::default()
    }
}

fn dev_by(id: DeviceID, introduced_by: DeviceID) -> config::DeviceConfiguration {
    config::DeviceConfiguration {
        device_id: id,
        introduced_by,
        ..Default::default()
    }
}

fn pdev(id: DeviceID) -> protocol::Device {
    protocol::Device {
        id,
        ..Default::default()
    }
}

#[test]
fn test_cluster_config() {
    let t = T::new();
    let mut cfg = config::new(*DEVICE1);
    cfg.options.min_home_disk_free.value = 0.0; // avoids unnecessary free space checks
    cfg.devices = vec![dev_introducer(*DEVICE1, true), dev(*DEVICE2)];
    cfg.folders = vec![
        folder_cfg("folder1", "testdata1", &[fdev(*DEVICE1), fdev(*DEVICE2)]),
        config::FolderConfiguration {
            paused: true, // should still be included
            ..folder_cfg("folder2", "testdata2", &[fdev(*DEVICE1), fdev(*DEVICE2)])
        },
        folder_cfg(
            "folder3",
            "testdata3",
            &[
                fdev(*DEVICE1),
                // should not be included, does not include device2
            ],
        ),
    ];

    let (wrapper, cancel) = new_config_wrapper(cfg);
    go::defer!(cancel.cancel());
    let m = new_test_model(&t, wrapper, *MY_ID, Vec::new());
    m.serve_background();
    go::defer!(cleanup_model(&m));

    let (cm, _) = m.generate_cluster_config(*DEVICE2);

    assert_eq!(cm.folders.len(), 2, "Incorrect number of folders");

    for (r, id) in cm.folders.iter().zip(["folder1", "folder2"]) {
        assert_eq!(r.id, id, "Incorrect folder");
        assert_eq!(r.devices.len(), 2, "Incorrect number of devices");
        assert_eq!(r.devices[0].id, *DEVICE1, "Incorrect device ID");
        assert!(
            r.devices[0].introducer,
            "Device1 should be flagged as Introducer"
        );
        assert_eq!(r.devices[1].id, *DEVICE2, "Incorrect device ID");
        assert!(
            !r.devices[1].introducer,
            "Device2 should not be flagged as Introducer"
        );
    }
}

#[test]
fn test_cluster_config_encrypted() {
    let t = T::new();
    let mut cfg = config::new(*DEVICE1);
    cfg.options.min_home_disk_free.value = 0.0; // avoids unnecessary free space checks
    cfg.devices = vec![dev(*DEVICE1), dev(*DEVICE2)];
    cfg.folders = vec![
        folder_cfg(
            "folder1",
            "testdata1",
            &[
                fdev_enc(*DEVICE1, "trololol"), // not included, untrusted
                fdev(*DEVICE2),
            ],
        ),
        folder_cfg(
            "folder2",
            "testdata2",
            &[
                fdev_enc(*DEVICE1, "trololol"), // not included, untrusted
                fdev_enc(*DEVICE2, "trololol"), // included, is destinationd device
            ],
        ),
        folder_cfg(
            "folder3",
            "testdata3",
            &[
                fdev(*DEVICE1),
                // should not be included, does not include device2
            ],
        ),
    ];

    let (wrapper, cancel) = new_config_wrapper(cfg);
    go::defer!(cancel.cancel());
    let m = new_test_model(&t, wrapper, *MY_ID, Vec::new());
    m.serve_background();
    go::defer!(cleanup_model(&m));

    let (cm, _) = m.generate_cluster_config(*DEVICE2);

    assert_eq!(cm.folders.len(), 2, "Incorrect number of folders");

    for (r, id) in cm.folders.iter().zip(["folder1", "folder2"]) {
        assert_eq!(r.id, id, "Incorrect folder");
        assert_eq!(r.devices.len(), 1, "Incorrect number of devices");
        assert_eq!(r.devices[0].id, *DEVICE2, "Incorrect device ID");
    }
}

fn introducer_cfg(
    devices: Vec<config::DeviceConfiguration>,
    folder1: &[config::FolderDeviceConfiguration],
    folder2: &[config::FolderDeviceConfiguration],
) -> config::Configuration {
    config::Configuration {
        version: config::CURRENT_VERSION,
        devices,
        folders: vec![
            folder_cfg("folder1", "testdata", folder1),
            folder_cfg("folder2", "testdata", folder2),
        ],
        ..Default::default()
    }
}

#[test]
fn test_introducer() {
    let t = T::new();
    let introduced_by_anyone = DeviceID::default();

    // LocalDeviceID is a magic value meaning don't check introducer
    let contains =
        |cfg: &config::FolderConfiguration, id: DeviceID, introduced_by: DeviceID| -> bool {
            for dev in &cfg.devices {
                if dev.device_id.equals(&id) {
                    if introduced_by.equals(&introduced_by_anyone) {
                        return true;
                    }
                    return dev.introduced_by.equals(&introduced_by);
                }
            }
            false
        };

    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, true)],
            &[fdev(*DEVICE1)],
            &[fdev(*DEVICE1)],
        ),
    );
    let mut cc = basic_cluster_config(*MY_ID, *DEVICE1, &["folder1", "folder2"]);
    cc.folders[0].devices.push(protocol::Device {
        id: *DEVICE2,
        introducer: true,
        skip_introduction_removals: true,
        ..Default::default()
    });
    cc.folders[1].devices.push(protocol::Device {
        id: *DEVICE2,
        introducer: true,
        skip_introduction_removals: true,
        encryption_password_token: b"faketoken".to_vec(),
        ..Default::default()
    });
    let _ = m.cluster_config(&device1_conn(), cc);

    match m.cfg.device(*DEVICE2) {
        Some(new_dev) if new_dev.introducer && new_dev.skip_introduction_removals => {}
        _ => panic!("device 2 missing or wrong flags"),
    }

    assert!(
        contains(&m.cfg.folders()["folder1"], *DEVICE2, *DEVICE1),
        "expected folder 1 to have device2 introduced by device 1"
    );

    for dev_cfg in &m.cfg.folders()["folder2"].devices {
        assert_ne!(
            dev_cfg.device_id, *DEVICE2,
            "Device was added even though it's untrusted"
        );
    }

    cleanup_model(&m);
    cancel.cancel();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, true), dev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1)],
        ),
    );
    let mut cc = basic_cluster_config(*MY_ID, *DEVICE1, &["folder2"]);
    cc.folders[0].devices.push(protocol::Device {
        id: *DEVICE2,
        introducer: true,
        skip_introduction_removals: true,
        ..Default::default()
    });
    let _ = m.cluster_config(&device1_conn(), cc);

    // Should not get introducer, as it's already unset, and it's an existing device.
    match m.cfg.device(*DEVICE2) {
        Some(new_dev) if !new_dev.introducer && !new_dev.skip_introduction_removals => {}
        _ => panic!("device 2 missing or changed flags"),
    }

    assert!(
        !contains(&m.cfg.folders()["folder1"], *DEVICE2, introduced_by_anyone),
        "expected device 2 to be removed from folder 1"
    );

    assert!(
        contains(&m.cfg.folders()["folder2"], *DEVICE2, *DEVICE1),
        "expected device 2 to be added to folder 2"
    );

    cleanup_model(&m);
    cancel.cancel();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, true), dev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
        ),
    );
    let _ = m.cluster_config(&device1_conn(), ClusterConfig::default());

    assert!(
        m.cfg.device(*DEVICE2).is_none(),
        "device 2 should have been removed"
    );

    assert!(
        !contains(&m.cfg.folders()["folder1"], *DEVICE2, introduced_by_anyone),
        "expected device 2 to be removed from folder 1"
    );

    assert!(
        !contains(&m.cfg.folders()["folder2"], *DEVICE2, introduced_by_anyone),
        "expected device 2 to be removed from folder 2"
    );

    // Two cases when removals should not happen
    // 1. Introducer flag no longer set on device

    cleanup_model(&m);
    cancel.cancel();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, false), dev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
        ),
    );
    let _ = m.cluster_config(&device1_conn(), ClusterConfig::default());

    assert!(
        m.cfg.device(*DEVICE2).is_some(),
        "device 2 should not have been removed"
    );

    assert!(
        contains(&m.cfg.folders()["folder1"], *DEVICE2, *DEVICE1),
        "expected device 2 not to be removed from folder 1"
    );

    assert!(
        contains(&m.cfg.folders()["folder2"], *DEVICE2, *DEVICE1),
        "expected device 2 not to be removed from folder 2"
    );

    // 2. SkipIntroductionRemovals is set

    cleanup_model(&m);
    cancel.cancel();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![
                config::DeviceConfiguration {
                    device_id: *DEVICE1,
                    introducer: true,
                    skip_introduction_removals: true,
                    ..Default::default()
                },
                dev_by(*DEVICE2, *DEVICE1),
            ],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1)],
        ),
    );
    let mut cc = basic_cluster_config(*MY_ID, *DEVICE1, &["folder2"]);
    cc.folders[0].devices.push(protocol::Device {
        id: *DEVICE2,
        introducer: true,
        skip_introduction_removals: true,
        ..Default::default()
    });
    let _ = m.cluster_config(&device1_conn(), cc);

    assert!(
        m.cfg.device(*DEVICE2).is_some(),
        "device 2 should not have been removed"
    );

    assert!(
        contains(&m.cfg.folders()["folder1"], *DEVICE2, *DEVICE1),
        "expected device 2 not to be removed from folder 1"
    );

    assert!(
        contains(&m.cfg.folders()["folder2"], *DEVICE2, *DEVICE1),
        "expected device 2 not to be added to folder 2"
    );

    // Test device not being removed as it's shared without an introducer.

    cleanup_model(&m);
    cancel.cancel();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, true), dev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev(*DEVICE2)],
        ),
    );
    let _ = m.cluster_config(&device1_conn(), ClusterConfig::default());

    assert!(
        m.cfg.device(*DEVICE2).is_some(),
        "device 2 should not have been removed"
    );

    assert!(
        !contains(&m.cfg.folders()["folder1"], *DEVICE2, introduced_by_anyone),
        "expected device 2 to be removed from folder 1"
    );

    assert!(
        contains(&m.cfg.folders()["folder2"], *DEVICE2, introduced_by_anyone),
        "expected device 2 not to be removed from folder 2"
    );

    // Test device not being removed as it's shared by a different introducer.

    cleanup_model(&m);
    cancel.cancel();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, true), dev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *DEVICE1)],
            &[fdev(*DEVICE1), fdev_by(*DEVICE2, *MY_ID)],
        ),
    );
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let _ = m.cluster_config(&device1_conn(), ClusterConfig::default());

    assert!(
        m.cfg.device(*DEVICE2).is_some(),
        "device 2 should not have been removed"
    );

    assert!(
        !contains(&m.cfg.folders()["folder1"], *DEVICE2, introduced_by_anyone),
        "expected device 2 to be removed from folder 1"
    );

    assert!(
        contains(&m.cfg.folders()["folder2"], *DEVICE2, introduced_by_anyone),
        "expected device 2 not to be removed from folder 2"
    );
}

/// An introducer announcing a folder that we have, but that is not shared
/// with the introducer, must not get devices added to it on the introducer's
/// behalf. Not even the introducer itself.
#[test]
fn test_introducer_not_shared_folder() {
    let t = T::new();
    let (m, cancel) = new_state(
        &t,
        introducer_cfg(
            vec![dev_introducer(*DEVICE1, true), dev(*DEVICE2)],
            // Shared with device2, but not with the introducer.
            &[fdev(*DEVICE2)],
            // Shared with the introducer.
            &[fdev(*DEVICE1)],
        ),
    );
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());

    // The introducer announces that it shares folder1 with itself and
    // device2, and folder2 with device2.
    let mut cc = basic_cluster_config(*MY_ID, *DEVICE1, &["folder1", "folder2"]);
    cc.folders[0].devices.push(pdev(*DEVICE2));
    cc.folders[1].devices.push(pdev(*DEVICE2));
    let _ = m.cluster_config(&device1_conn(), cc);

    // The introducer must not have added itself to folder1, which is not
    // shared with it, and the existing sharing must be untouched.
    let folder1 = m.cfg.folders()["folder1"].clone();
    assert!(
        !folder1.shared_with(*DEVICE1),
        "introducer added itself to a folder not shared with it"
    );
    assert!(
        folder1.shared_with(*DEVICE2),
        "expected folder 1 to still be shared with device 2"
    );

    // Introductions must still happen for folders shared with the
    // introducer.
    let folder2 = m.cfg.folders()["folder2"].clone();
    match folder2.device(*DEVICE2) {
        Some(dev) if dev.introduced_by.equals(&DEVICE1) => {}
        _ => panic!("expected device 2 to be introduced to folder 2 by device 1"),
    }
}

#[test]
fn test_issue4897() {
    let t = T::new();
    let (m, cancel) = new_state(
        &t,
        config::Configuration {
            version: config::CURRENT_VERSION,
            devices: vec![dev_introducer(*DEVICE1, true)],
            folders: vec![config::FolderConfiguration {
                paused: true,
                ..folder_cfg("folder1", "testdata", &[fdev(*DEVICE1)])
            }],
            ..Default::default()
        },
    );
    go::defer!(cleanup_model(&m));
    cancel.cancel();

    let (cm, _) = m.generate_cluster_config(*DEVICE1);
    assert_eq!(
        cm.folders.len(),
        1,
        "Cluster config contains {} folders, expected 1",
        cm.folders.len()
    );
}

/// TestIssue5063 is about a panic in connection with modifying config in quick
/// succession, related with auto accepted folders. It's unclear what exactly, a
/// relevant bit seems to be here:
/// PR-comments: https://github.com/syncthing/syncthing/pull/5069/files#r203146546
/// Issue: https://github.com/syncthing/syncthing/pull/5509
#[test]
fn test_issue5063() {
    let t = T::new();
    let (m, cancel, conns) = new_state_with_conns(&t, DEFAULTS.default_auto_accept_cfg.clone());
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());

    // Go walks m.connections under m.mut and type-asserts each to
    // *fakeConnection; those are the connections newState added.
    let mut closers = Vec::new();
    {
        let st = m.mut_.write();
        for conn in &conns {
            let id = protocol::ConnectionInfo::connection_id(&**conn);
            let Some(c) = st.connections.get(&id).cloned() else {
                continue;
            };
            conn.connection.close_calls(|_| {});
            closers.push(c);
        }
    }
    let model = m.model.clone();
    go::defer!(for c in &closers {
        model.closed(c, crate::ERR_STOPPED.clone()); // to unblock deferred m.Stop()
    });

    let wg = WaitGroup::new();
    let failures = Arc::new(Mutex::new(Vec::<String>::new()));

    let add_and_verify = {
        let m = m.clone();
        let failures = failures.clone();
        move |id: String| {
            let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));
            match m.cfg.folder(&id) {
                Some(fcfg) if fcfg.shared_with(*DEVICE1) => {}
                _ => failures.lock().push(format!("expected shared {id}")),
            }
        }
    };

    let reps = 10;
    let mut ids = Vec::with_capacity(reps);
    for _ in 0..reps {
        let id = rand::string(8);
        ids.push(id.clone());
        let add_and_verify = add_and_verify.clone();
        wg.go("add_and_verify", move || add_and_verify(id));
    }

    let (finished_tx, finished) = go::chan::bounded::<()>(0);
    {
        let wg = wg.clone();
        std::thread::spawn(move || {
            wg.wait();
            drop(finished_tx);
        });
    }
    go::chan::select! {
        recv(finished) -> _ => {}
        recv(go::chan::after(Duration::from_secs(10))) -> _ => {
            panic!("Timed out before all devices were added");
        }
    }
    let failures = failures.lock().clone();
    assert!(failures.is_empty(), "{failures:?}");
}

#[test]
fn test_auto_accept_rejected() {
    let t = T::new();
    // Nothing happens if AutoAcceptFolders not set
    let mut tcfg = DEFAULTS.default_auto_accept_cfg.copy();
    for dev in &mut tcfg.devices {
        dev.auto_accept_folders = false;
    }
    let (m, cancel) = new_state(&t, tcfg);
    // defer cleanupModel(m)
    go::defer!(cancel.cancel());
    let id = rand::string(8);
    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));

    if let Some(cfg) = m.cfg.folder(&id) {
        assert!(!cfg.shared_with(*DEVICE1), "unexpected shared {id}");
    }
}

/// Go's "if fcfg, ok := m.cfg.Folder(id); !ok || !fcfg.SharedWith(dev)".
fn shared(m: &TestModel, id: &str, dev: DeviceID) -> bool {
    m.cfg.folder(id).is_some_and(|f| f.shared_with(dev))
}

/// Go's "if fcfg, ok := m.cfg.Folder(id); !ok || fcfg.SharedWith(dev)".
fn present_unshared(m: &TestModel, id: &str, dev: DeviceID) -> bool {
    m.cfg.folder(id).is_some_and(|f| !f.shared_with(dev))
}

/// Go's "defer os.RemoveAll(id)".
fn remove_all_later(id: &str) -> impl Drop + use<> {
    let id = id.to_string();
    go::macros::DeferGuard::new(move || {
        let _ = std::fs::remove_dir_all(&id);
    })
}

#[test]
fn test_auto_accept_new_folder() {
    let t = T::new();
    // New folder
    let (m, cancel) = new_state(&t, DEFAULTS.default_auto_accept_cfg.clone());
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let id = rand::string(8);
    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));
    assert!(shared(&m, &id, *DEVICE1), "expected shared {id}");
}

#[test]
fn test_auto_accept_new_folder_from_two_devices() {
    let t = T::new();
    let (m, cancel) = new_state(&t, DEFAULTS.default_auto_accept_cfg.clone());
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let id = rand::string(8);
    let _rm = remove_all_later(&id);
    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));
    assert!(shared(&m, &id, *DEVICE1), "expected shared {id}");
    assert!(
        present_unshared(&m, &id, *DEVICE2),
        "unexpected expected shared {id}"
    );
    let _ = m.cluster_config(&device2_conn(), create_cluster_config(*DEVICE2, &[&id]));
    assert!(shared(&m, &id, *DEVICE2), "expected shared {id}");
}

#[test]
fn test_auto_accept_new_folder_from_only_one_device() {
    let t = T::new();
    let mut modified_cfg = DEFAULTS.default_auto_accept_cfg.copy();
    modified_cfg.devices[2].auto_accept_folders = false;
    let (m, cancel) = new_state(&t, modified_cfg);
    let id = rand::string(8);
    let _rm = remove_all_later(&id);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));
    assert!(shared(&m, &id, *DEVICE1), "expected shared {id}");
    assert!(
        present_unshared(&m, &id, *DEVICE2),
        "unexpected expected shared {id}"
    );
    let _ = m.cluster_config(&device2_conn(), create_cluster_config(*DEVICE2, &[&id]));
    assert!(
        present_unshared(&m, &id, *DEVICE2),
        "unexpected shared {id}"
    );
}

#[test]
fn test_auto_accept_new_folder_premutations_no_panic() {
    let t = T::new();
    let id = rand::string(8);
    let label = rand::string(8);
    let folder = |id: &str, label: &str| protocol::Folder {
        id: id.to_string(),
        label: label.to_string(),
        ..Default::default()
    };
    let premutations = vec![
        folder(&id, &id),
        folder(&id, &label),
        folder(&label, &id),
        folder(&label, &label),
    ];
    let mut local_folders = premutations.clone();
    local_folders.push(protocol::Folder::default());
    for local_folder in &local_folders {
        for local_folder_paused in [false, true] {
            for dev1folder in &premutations {
                for dev2folder in &premutations {
                    let mut cfg = DEFAULTS.default_auto_accept_cfg.copy();
                    if !local_folder.label.is_empty() {
                        let mut fcfg = new_folder_configuration(
                            &*DEFAULTS.default_cfg_wrapper,
                            &local_folder.id,
                            &local_folder.label,
                            config::FILESYSTEM_TYPE_FAKE,
                            &local_folder.id,
                        );
                        fcfg.paused = local_folder_paused;
                        cfg.folders.push(fcfg);
                    }
                    let (m, cancel) = new_state(&t, cfg);
                    let _ = m.cluster_config(
                        &device1_conn(),
                        ClusterConfig {
                            folders: vec![dev1folder.clone()],
                            ..Default::default()
                        },
                    );
                    let _ = m.cluster_config(
                        &device2_conn(),
                        ClusterConfig {
                            folders: vec![dev2folder.clone()],
                            ..Default::default()
                        },
                    );
                    cleanup_model(&m);
                    cancel.cancel();
                }
            }
        }
    }
}

#[test]
fn test_auto_accept_multiple_folders() {
    let t = T::new();
    // Multiple new folders
    let id1 = rand::string(8);
    let _rm1 = remove_all_later(&id1);
    let id2 = rand::string(8);
    let _rm2 = remove_all_later(&id2);
    let (m, cancel) = new_state(&t, DEFAULTS.default_auto_accept_cfg.clone());
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let _ = m.cluster_config(
        &device1_conn(),
        create_cluster_config(*DEVICE1, &[&id1, &id2]),
    );
    assert!(shared(&m, &id1, *DEVICE1), "expected shared {id1}");
    assert!(shared(&m, &id2, *DEVICE1), "expected shared {id2}");
}

#[test]
fn test_auto_accept_existing_folder() {
    let t = T::new();
    // Existing folder
    let id = rand::string(8);
    let id_other = rand::string(8); // To check that path does not get changed.

    let mut tcfg = DEFAULTS.default_auto_accept_cfg.copy();
    tcfg.folders = vec![folder_cfg(&id, &id_other, &[])]; // To check that path does not get changed.
    let (m, cancel) = new_state(&t, tcfg);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    assert!(
        present_unshared(&m, &id, *DEVICE1),
        "missing folder, or shared {id}"
    );
    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));

    match m.cfg.folder(&id) {
        Some(fcfg) if fcfg.shared_with(*DEVICE1) && fcfg.path == id_other => {}
        _ => panic!("missing folder, or unshared, or path changed {id}"),
    }
}

#[test]
fn test_auto_accept_new_and_existing_folder() {
    let t = T::new();
    // New and existing folder
    let id1 = rand::string(8);
    let id2 = rand::string(8);

    let mut tcfg = DEFAULTS.default_auto_accept_cfg.copy();
    tcfg.folders = vec![folder_cfg(&id1, &id1, &[])]; // from previous test case, to verify that path doesn't get changed.
    let (m, cancel) = new_state(&t, tcfg);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    assert!(
        present_unshared(&m, &id1, *DEVICE1),
        "missing folder, or shared {id1}"
    );
    let _ = m.cluster_config(
        &device1_conn(),
        create_cluster_config(*DEVICE1, &[&id1, &id2]),
    );

    for (i, id) in [&id1, &id2].into_iter().enumerate() {
        assert!(
            shared(&m, id, *DEVICE1),
            "missing folder, or unshared {i} {id}"
        );
    }
}

#[test]
fn test_auto_accept_already_shared() {
    let t = T::new();
    // Already shared
    let id = rand::string(8);
    let mut tcfg = DEFAULTS.default_auto_accept_cfg.copy();
    tcfg.folders = vec![folder_cfg(&id, &id, &[fdev(*DEVICE1)])];
    let (m, cancel) = new_state(&t, tcfg);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    assert!(
        shared(&m, &id, *DEVICE1),
        "missing folder, or not shared {id}"
    );
    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[&id]));

    assert!(
        shared(&m, &id, *DEVICE1),
        "missing folder, or not shared {id}"
    );
}

#[test]
fn test_auto_accept_name_conflict() {
    let t = T::new();
    let ffs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(32), &[]);
    let id = rand::string(8);
    let label = rand::string(8);
    let _ = ffs.mkdir_all(&id, fs::FileMode(0o777));
    let _ = ffs.mkdir_all(&label, fs::FileMode(0o777));
    let (m, cancel) = new_state(&t, DEFAULTS.default_auto_accept_cfg.clone());
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let _ = m.cluster_config(
        &device1_conn(),
        ClusterConfig {
            folders: vec![protocol::Folder {
                id: id.clone(),
                label: label.clone(),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    assert!(!shared(&m, &id, *DEVICE1), "unexpected folder {id}");
}

#[test]
fn test_auto_accept_prefers_label() {
    let t = T::new();
    // Prefers label, falls back to ID.
    let (m, cancel) = new_state(&t, DEFAULTS.default_auto_accept_cfg.clone());
    let id = rand::string(8);
    let label = rand::string(8);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let mut cc = ClusterConfig {
        folders: vec![protocol::Folder {
            id: id.clone(),
            label: label.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };
    add_folder_devices_to_cluster_config(&mut cc, *DEVICE1);
    let _ = m.cluster_config(&device1_conn(), cc);
    let fcfg = m.cfg.folder(&id);
    let path = fcfg.as_ref().map(|f| f.path.clone()).unwrap_or_default();
    assert!(
        fcfg.is_some_and(|f| f.shared_with(*DEVICE1) && f.path.ends_with(&label)),
        "expected shared, or wrong path {id} {label} {path}"
    );
}

#[test]
fn test_auto_accept_falls_back_to_id() {
    let t = T::new();
    // Prefers label, falls back to ID.
    let (m, cancel) = new_state(&t, DEFAULTS.default_auto_accept_cfg.clone());
    let ffs = DEFAULTS.default_folder_config.filesystem(&[]);
    let id = rand::string(8);
    let label = rand::string(8);
    must(ffs.mkdir_all(&label, fs::FileMode(0o777)));
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    let mut cc = ClusterConfig {
        folders: vec![protocol::Folder {
            id: id.clone(),
            label: label.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };
    add_folder_devices_to_cluster_config(&mut cc, *DEVICE1);
    let _ = m.cluster_config(&device1_conn(), cc);
    let fcfg = m.cfg.folder(&id).expect("folder configuration missing");
    assert!(
        fcfg.shared_with(*DEVICE1),
        "folder is not shared with device1"
    );
}

/// The shared body of TestAutoAcceptPausedWhenFolderConfig(Not)Changed
/// after the folder configuration is built.
fn auto_accept_paused(t: &T, id: &str, id_other: &str, fcfg: config::FolderConfiguration) {
    let mut tcfg = DEFAULTS.default_auto_accept_cfg.copy();
    tcfg.folders = vec![fcfg];
    let (m, cancel) = new_state(t, tcfg);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());
    assert!(
        shared(&m, id, *DEVICE1),
        "missing folder, or not shared {id}"
    );
    assert!(
        m.folder_runners.get(&id.to_string()).is_none(),
        "folder running?"
    );

    let _ = m.cluster_config(&device1_conn(), create_cluster_config(*DEVICE1, &[id]));
    m.generate_cluster_config(*DEVICE1);

    match m.cfg.folder(id) {
        None => panic!("missing folder"),
        Some(fcfg) if fcfg.path != id_other => panic!("folder path changed"),
        Some(fcfg) => {
            if fcfg.device_ids().contains(&DEVICE1) {
                return;
            }
            panic!("device missing");
        }
    }
}

#[test]
fn test_auto_accept_paused_when_folder_config_changed() {
    let t = T::new();
    // Existing folder
    let id = rand::string(8);
    let id_other = rand::string(8); // To check that path does not get changed.

    let mut fcfg = new_folder_configuration(
        &*DEFAULTS.default_cfg_wrapper,
        &id,
        "",
        config::FILESYSTEM_TYPE_FAKE,
        &id_other,
    );
    fcfg.paused = true;
    // The order of devices here is wrong (cfg.clean() sorts them), which will cause the folder to restart.
    // Because of the restart, folder gets removed from m.deviceFolder, which means that generateClusterConfig will not panic.
    // This wasn't an issue before, yet keeping the test case to prove that it still isn't.
    fcfg.devices.push(fdev(*DEVICE1));
    auto_accept_paused(&t, &id, &id_other, fcfg);
}

#[test]
fn test_auto_accept_paused_when_folder_config_not_changed() {
    let t = T::new();
    // Existing folder
    let id = rand::string(8);
    let id_other = rand::string(8); // To check that path does not get changed.

    let mut fcfg = new_folder_configuration(
        &*DEFAULTS.default_cfg_wrapper,
        &id,
        "",
        config::FILESYSTEM_TYPE_FAKE,
        &id_other,
    );
    fcfg.paused = true;
    // The new folder is exactly the same as the one constructed by handleAutoAccept, which means
    // the folder will not be restarted (even if it's paused), yet handleAutoAccept used to add the folder
    // to m.deviceFolders which had caused panics when calling generateClusterConfig, as the folder
    // did not have a file set.
    fcfg.devices.insert(0, fdev(*DEVICE1)); // Need to ensure this device order to avoid folder restart.
    auto_accept_paused(&t, &id, &id_other, fcfg);
}

#[test]
fn test_auto_accept_enc() {
    let t = T::new();
    let tcfg = DEFAULTS.default_auto_accept_cfg.copy();
    let (m, cancel) = new_state(&t, tcfg);
    go::defer!(cleanup_model(&m));
    go::defer!(cancel.cancel());

    let id = rand::string(8);
    let _rm = remove_all_later(&id);

    let token = b"token".to_vec();
    let basic_cc = |id: &str| ClusterConfig {
        folders: vec![protocol::Folder {
            id: id.to_string(),
            label: id.to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };

    // Earlier tests might cause the connection to get closed, thus ClusterConfig
    // would panic.
    let cluster_config = |device_id: DeviceID, cm: ClusterConfig| {
        let conn = new_fake_connection(device_id, as_model(&m));
        m.add_connection(as_conn(&conn), Hello::default());
        let _ = m.cluster_config(&as_conn(&conn), cm);
    };

    cluster_config(*DEVICE1, basic_cc(&id));
    assert!(m.cfg.folder(&id).is_none(), "unexpected added");
    let mut cc = basic_cc(&id);
    cc.folders[0].devices = vec![pdev(*DEVICE1)];
    cluster_config(*DEVICE1, cc);
    assert!(m.cfg.folder(&id).is_none(), "unexpected added");
    let mut cc = basic_cc(&id);
    cc.folders[0].devices = vec![pdev(*MY_ID)];
    cluster_config(*DEVICE1, cc);
    assert!(m.cfg.folder(&id).is_none(), "unexpected added");

    // New folder, encrypted -> add as enc

    let mut cc = create_cluster_config(*DEVICE1, &[&id]);
    cc.folders[0].devices[1].encryption_password_token = token.clone();
    cluster_config(*DEVICE1, cc);
    let cfg = m.cfg.folder(&id).expect("unexpected unadded");
    assert!(cfg.shared_with(*DEVICE1), "unexpected unshared");
    assert_eq!(
        cfg.r#type,
        config::FOLDER_TYPE_RECEIVE_ENCRYPTED,
        "Folder not added as receiveEncrypted"
    );

    // New device, unencrypted on encrypted folder -> reject

    cluster_config(*DEVICE2, create_cluster_config(*DEVICE2, &[&id]));
    assert!(
        !m.cfg.folder(&id).unwrap_or_default().shared_with(*DEVICE2),
        "unexpected shared"
    );

    // New device, encrypted on encrypted folder -> share

    let mut cc = create_cluster_config(*DEVICE2, &[&id]);
    cc.folders[0].devices[1].encryption_password_token = token.clone();
    cluster_config(*DEVICE2, cc);
    assert!(
        m.cfg.folder(&id).unwrap_or_default().shared_with(*DEVICE2),
        "unexpected unshared"
    );

    // New folder, no encrypted -> add "normal"

    let id = rand::string(8);
    let _rm2 = remove_all_later(&id);

    cluster_config(*DEVICE1, create_cluster_config(*DEVICE1, &[&id]));
    let cfg = m.cfg.folder(&id).expect("unexpected unadded");
    assert!(cfg.shared_with(*DEVICE1), "unexpected unshared");
    assert_eq!(
        cfg.r#type,
        config::FOLDER_TYPE_SEND_RECEIVE,
        "Folder not added as send-receive"
    );

    // New device, encrypted on unencrypted folder -> reject

    let mut cc = create_cluster_config(*DEVICE2, &[&id]);
    cc.folders[0].devices[1].encryption_password_token = token;
    cluster_config(*DEVICE2, cc);
    assert!(
        !m.cfg.folder(&id).unwrap_or_default().shared_with(*DEVICE2),
        "unexpected shared"
    );

    // New device, unencrypted on unencrypted folder -> share

    cluster_config(*DEVICE2, create_cluster_config(*DEVICE2, &[&id]));
    assert!(
        m.cfg.folder(&id).unwrap_or_default().shared_with(*DEVICE2),
        "unexpected unshared"
    );
}

#[test]
fn test_ignores() {
    let t = T::new();
    let (w, cancel) = new_config_wrapper(DEFAULTS.default_cfg.clone());
    go::defer!(cancel.cancel());
    let m = setup_model(&t, w.clone());
    go::defer!(cleanup_model(&m));
    for paused in [false, true] {
        let mut cfg = w.raw_copy();
        cfg.folders[0].paused = paused;
        replace(&*w, cfg);
        let pattern_sets: [Vec<String>; 3] = [
            vec![".*".to_string(), "quux".to_string()],
            vec!["pox".to_string()],
            vec![],
        ];
        for patterns in &pattern_sets {
            must(m.set_ignores("default", patterns));
            let (lines, _, err) = m.load_ignores("default");
            must(err.map_or(Ok(()), Err));
            assert_eq!(&lines, patterns, "ignores");
            let stored = w.folder("default").unwrap_or_default();
            assert_eq!(&stored.ignore_patterns, patterns, "config ignores");
        }
    }
    let (_, _, err) = m.load_ignores("missing");
    assert!(err.is_some(), "missing folder accepted");
    assert!(
        m.set_ignores("missing", &[]).is_err(),
        "missing folder accepted"
    );
}

#[track_caller]
fn wait_for_state(sub: &Arc<dyn events::Subscription>, folder: &str, expected: &str) {
    let timeout = go::chan::after(Duration::from_secs(5));
    let mut err = String::new();
    loop {
        go::chan::select! {
            recv(sub.c()) -> ev => {
                let ev = ev.expect("subscription closed");
                let data = ev
                    .data_as::<serde_json::Value>()
                    .expect("state change data is a JSON object");
                if data["folder"].as_str() == Some(folder) {
                    err = data["error"].as_str().unwrap_or_default().to_string();
                    if err == expected {
                        return;
                    }
                }
            }
            recv(timeout) -> _ => {
                panic!("Timed out waiting for status: {expected}, current status: {err}");
            }
        }
    }
}

fn scan_recovery(t: &T, folder_type: config::FolderType, must_remove: bool) {
    let fcfg = config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_FAKE,
        id: "default".to_string(),
        path: rand::string(32),
        r#type: folder_type,
        rescan_interval_s: 1,
        marker_name: config::DEFAULT_MARKER_NAME.to_string(),
        ..Default::default()
    };
    let (cfg, cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        folders: vec![fcfg.clone()],
        devices: vec![dev(*DEVICE1)],
        ..Default::default()
    });
    go::defer!(cancel.cancel());
    let m = new_test_model(t, cfg, *MY_ID, Vec::new());

    let _ = m.sdb.update(
        "default",
        protocol::LOCAL_DEVICE_ID,
        &[FileInfo {
            name: "dummyfile".to_string(),
            version: Vector {
                counters: vec![Counter {
                    id: protocol::ShortID(42),
                    value: 1,
                }],
            },
            ..Default::default()
        }],
        &[],
    );

    let ffs = fcfg.filesystem(&[]);

    // Remove marker to generate an error
    let res = ffs.remove(&fcfg.marker_name);
    if must_remove {
        must(res);
    }

    let sub = m.ev_logger.subscribe(events::STATE_CHANGED);
    go::defer!(sub.unsubscribe());
    m.serve_background();
    go::defer!(cleanup_model(&m));

    wait_for_state(&sub, "default", &config::ERR_MARKER_MISSING.error());

    let fd = must_v(ffs.create(config::DEFAULT_MARKER_NAME));
    let _ = fd.close();

    wait_for_state(&sub, "default", "");
}

#[test]
fn test_ro_scan_recovery() {
    let t = T::new();
    scan_recovery(&t, config::FOLDER_TYPE_SEND_ONLY, false);
}

#[test]
fn test_rw_scan_recovery() {
    let t = T::new();
    // Generate error
    scan_recovery(&t, config::FOLDER_TYPE_SEND_RECEIVE, true);
}

#[test]
fn test_global_directory_tree() {
    let t = T::new();
    let (m, conn, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    let mut seq = 0i64;
    let mut b = |isfile: bool, path: &[&str]| -> FileInfo {
        let mut typ = protocol::FILE_INFO_TYPE_DIRECTORY;
        let mut blocks = Vec::new();
        let mut size = 0i64;

        if isfile {
            typ = protocol::FILE_INFO_TYPE_FILE;
            blocks = vec![BlockInfo {
                offset: 0x0,
                size: 0xa,
                hash: vec![
                    0x2f, 0x72, 0xcc, 0x11, 0xa6, 0xfc, 0xd0, 0x27, 0x1e, 0xce, 0xf8, 0xc6, 0x10,
                    0x56, 0xee, 0x1e, 0xb1, 0x24, 0x3b, 0xe3, 0x80, 0x5b, 0xf9, 0xa9, 0xdf, 0x98,
                    0xf9, 0x2f, 0x76, 0x36, 0xb0, 0x5c,
                ],
            }];
            size = 0xa;
        }
        seq += 1;
        FileInfo {
            name: go::filepath::join(path),
            r#type: typ,
            modified_s: 0x666,
            blocks,
            size,
            sequence: seq,
            ..Default::default()
        }
    };
    let f = |name: &str| -> TreeEntry {
        TreeEntry {
            name: name.to_string(),
            mod_time: go::time::unix(0x666, 0),
            size: 0xa,
            r#type: protocol::FILE_INFO_TYPE_FILE.to_string(),
            children: Vec::new(),
        }
    };
    let d = |name: &str, entries: Vec<TreeEntry>| -> TreeEntry {
        TreeEntry {
            name: name.to_string(),
            mod_time: go::time::unix(0x666, 0),
            size: 0,
            r#type: protocol::FILE_INFO_TYPE_DIRECTORY.to_string(),
            children: entries,
        }
    };

    let testdata = vec![
        b(false, &["another"]),
        b(false, &["another", "directory"]),
        b(true, &["another", "directory", "afile"]),
        b(false, &["another", "directory", "with"]),
        b(false, &["another", "directory", "with", "a"]),
        b(true, &["another", "directory", "with", "a", "file"]),
        b(true, &["another", "directory", "with", "file"]),
        b(true, &["another", "file"]),
        b(false, &["other"]),
        b(false, &["other", "rand"]),
        b(false, &["other", "random"]),
        b(false, &["other", "random", "dir"]),
        b(false, &["other", "random", "dirx"]),
        b(false, &["other", "randomx"]),
        b(false, &["some"]),
        b(false, &["some", "directory"]),
        b(false, &["some", "directory", "with"]),
        b(false, &["some", "directory", "with", "a"]),
        b(true, &["some", "directory", "with", "a", "file"]),
        b(true, &["zzrootfile"]),
    ];
    let mut expected_result = vec![
        d(
            "another",
            vec![
                d(
                    "directory",
                    vec![
                        f("afile"),
                        d("with", vec![d("a", vec![f("file")]), f("file")]),
                    ],
                ),
                f("file"),
            ],
        ),
        d(
            "other",
            vec![
                d("rand", vec![]),
                d("random", vec![d("dir", vec![]), d("dirx", vec![])]),
                d("randomx", vec![]),
            ],
        ),
        d(
            "some",
            vec![d(
                "directory",
                vec![d("with", vec![d("a", vec![f("file")])])],
            )],
        ),
        f("zzrootfile"),
    ];

    let mm = |data: &[TreeEntry]| -> String {
        serde_json::to_string_pretty(data).expect("tree entries marshal")
    };

    must(m.index(
        &as_conn(&conn),
        Index {
            folder: "default".to_string(),
            files: testdata,
            ..Default::default()
        },
    ));

    let tree = |prefix: &str, levels: i64, dirs_only: bool| -> Vec<TreeEntry> {
        m.global_directory_tree("default", prefix, levels, dirs_only)
            .unwrap_or_default()
    };

    let result = tree("", -1, false);
    assert_eq!(
        mm(&result),
        mm(&expected_result),
        "Does not match:\n{}\n============\n{}",
        mm(&result),
        mm(&expected_result)
    );

    let result = tree("another", -1, false);
    let another = find_by_name(&mut expected_result, "another")
        .expect("another in the expected tree")
        .children
        .clone();
    assert_eq!(
        mm(&result),
        mm(&another),
        "Does not match:\n{}\n============\n{}",
        mm(&result),
        mm(&another)
    );

    let cases: Vec<(&str, i64, bool, Vec<TreeEntry>)> = vec![
        (
            "",
            0,
            false,
            vec![
                d("another", vec![]),
                d("other", vec![]),
                d("some", vec![]),
                f("zzrootfile"),
            ],
        ),
        (
            "",
            1,
            false,
            vec![
                d("another", vec![d("directory", vec![]), f("file")]),
                d(
                    "other",
                    vec![d("rand", vec![]), d("random", vec![]), d("randomx", vec![])],
                ),
                d("some", vec![d("directory", vec![])]),
                f("zzrootfile"),
            ],
        ),
        (
            "",
            -1,
            true,
            vec![
                d(
                    "another",
                    vec![d("directory", vec![d("with", vec![d("a", vec![])])])],
                ),
                d(
                    "other",
                    vec![
                        d("rand", vec![]),
                        d("random", vec![d("dir", vec![]), d("dirx", vec![])]),
                        d("randomx", vec![]),
                    ],
                ),
                d(
                    "some",
                    vec![d("directory", vec![d("with", vec![d("a", vec![])])])],
                ),
            ],
        ),
        (
            "",
            1,
            true,
            vec![
                d("another", vec![d("directory", vec![])]),
                d(
                    "other",
                    vec![d("rand", vec![]), d("random", vec![]), d("randomx", vec![])],
                ),
                d("some", vec![d("directory", vec![])]),
            ],
        ),
        ("another", 0, false, vec![d("directory", vec![]), f("file")]),
        ("some/directory", 0, false, vec![d("with", vec![])]),
        (
            "some/directory",
            1,
            false,
            vec![d("with", vec![d("a", vec![])])],
        ),
        (
            "some/directory",
            2,
            false,
            vec![d("with", vec![d("a", vec![f("file")])])],
        ),
        (
            "another",
            -1,
            true,
            vec![d("directory", vec![d("with", vec![d("a", vec![])])])],
        ),
        // No prefix matching!
        ("som", -1, false, vec![]),
    ];

    for (prefix, levels, dirs_only, current_result) in cases {
        let result = tree(prefix, levels, dirs_only);
        assert_eq!(
            mm(&result),
            mm(&current_result),
            "Does not match ({prefix:?}, {levels}, {dirs_only}):\n{}\n{}",
            mm(&result),
            mm(&current_result)
        );
    }
}

#[test]
fn test_issue3028() {
    let t = T::new();
    let (w, cancel) = new_config_wrapper(DEFAULTS.default_cfg.clone());
    go::defer!(cancel.cancel());
    let ffs = w.folder_list()[0].filesystem(&[]);
    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));

    // Create two files that we'll delete, one with a name that is a prefix of the other.

    write_file(&ffs, "testrm", b"Hello");
    write_file(&ffs, "testrm2", b"Hello");

    // Scan, and get a count of how many files are there now

    let subs = ["testrm".to_string(), "testrm2".to_string()];
    let _ = m.scan_folder_subdirs("default", &subs);
    let locorigfiles = must_v(m.local_size("default", protocol::LOCAL_DEVICE_ID)).files;
    let globorigfiles = must_v(m.global_size("default")).files;

    // Delete

    must(ffs.remove("testrm"));
    must(ffs.remove("testrm2"));

    // Verify that the number of files decreased by two and the number of
    // deleted files increases by two

    let _ = m.scan_folder_subdirs("default", &subs);
    let loc = must_v(m.local_size("default", protocol::LOCAL_DEVICE_ID));
    let glob = must_v(m.global_size("default"));

    assert_eq!(
        loc.files,
        locorigfiles - 2,
        "Incorrect local accounting; got {} current files, expected {}",
        loc.files,
        locorigfiles - 2
    );
    assert_eq!(
        glob.files,
        globorigfiles - 2,
        "Incorrect global accounting; got {} current files, expected {}",
        glob.files,
        globorigfiles - 2
    );
    assert_eq!(
        loc.deleted, 2,
        "Incorrect local accounting; got {} deleted files, expected 2",
        loc.deleted
    );
    assert_eq!(
        glob.deleted, 2,
        "Incorrect global accounting; got {} deleted files, expected 2",
        glob.deleted
    );
}

fn has_folder_cfg(m: &TestModel, id: &str) -> bool {
    m.mut_.read().folder_cfgs.contains_key(id)
}

#[test]
fn test_issue4357() {
    let t = T::new();
    let cfg = DEFAULTS.default_cfg_wrapper.raw_copy();
    // Create a separate wrapper not to pollute other tests.
    let (wrapper, cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        ..Default::default()
    });
    go::defer!(cancel.cancel());
    let m = new_test_model(&t, wrapper.clone(), *MY_ID, Vec::new());
    m.serve_background();
    go::defer!(cleanup_model(&m));

    // Force the model to wire itself and add the folders
    replace(&*wrapper, cfg.clone());

    assert!(has_folder_cfg(&m, "default"), "Folder should be running");

    let mut new_cfg = wrapper.raw_copy();
    new_cfg.folders[0].paused = true;

    replace(&*wrapper, new_cfg);

    assert!(
        !has_folder_cfg(&m, "default"),
        "Folder should not be running"
    );

    assert!(
        m.cfg.folder("default").is_some(),
        "should still have folder in config"
    );

    replace(
        &*wrapper,
        config::Configuration {
            version: config::CURRENT_VERSION,
            ..Default::default()
        },
    );

    assert!(
        m.cfg.folder("default").is_none(),
        "should not have folder in config"
    );

    // Add the folder back, should be running
    replace(&*wrapper, cfg);

    assert!(has_folder_cfg(&m, "default"), "Folder should be running");
    assert!(
        m.cfg.folder("default").is_some(),
        "should still have folder in config"
    );

    // Should not panic when removing a running folder.
    replace(
        &*wrapper,
        config::Configuration {
            version: config::CURRENT_VERSION,
            ..Default::default()
        },
    );

    assert!(
        !has_folder_cfg(&m, "default"),
        "Folder should not be running"
    );
    assert!(
        m.cfg.folder("default").is_none(),
        "should not have folder in config"
    );
}

#[test]
fn test_indexes_for_unknown_devices_dropped() {
    let t = T::new();
    let m = new_test_model(&t, DEFAULTS.default_cfg_wrapper.clone(), *MY_ID, Vec::new());

    let _ = m.sdb.drop_all_files("default", *DEVICE1);
    let _ = m.sdb.update("default", *DEVICE1, &gen_files(1), &[]);
    let _ = m.sdb.drop_all_files("default", *DEVICE2);
    let _ = m.sdb.update("default", *DEVICE2, &gen_files(1), &[]);

    match m.sdb.list_devices_for_folder("default") {
        Ok(devs) if devs.len() == 2 => {}
        res => panic!("expected two devices: {res:?}"),
    }

    let _ = m.new_folder(DEFAULTS.default_folder_config.clone());
    go::defer!(cleanup_model(&m));

    match m.sdb.list_devices_for_folder("default") {
        Ok(devs) if devs.len() == 1 => {}
        res => panic!("expected one device: {res:?}"),
    }
}

#[test]
fn test_shared_with_cleared_on_disconnect() {
    let t = T::new();
    let (wcfg, cancel) = new_config_wrapper(DEFAULTS.default_cfg.clone());
    go::defer!(cancel.cancel());
    add_device2(&*wcfg, wcfg.folder_list()[0].clone());

    let m = setup_model(&t, wcfg.clone());
    go::defer!(cleanup_model(&m));

    let conn1 = new_fake_connection(*DEVICE1, as_model(&m));
    m.add_connection(as_conn(&conn1), Hello::default());
    let conn2 = new_fake_connection(*DEVICE2, as_model(&m));
    m.add_connection(as_conn(&conn2), Hello::default());

    let cc = || ClusterConfig {
        folders: vec![protocol::Folder {
            id: "default".to_string(),
            devices: vec![pdev(*MY_ID), pdev(*DEVICE1), pdev(*DEVICE2)],
            ..Default::default()
        }],
        ..Default::default()
    };
    let _ = m.cluster_config(&as_conn(&conn1), cc());
    let _ = m.cluster_config(&as_conn(&conn2), cc());

    assert!(shared(&m, "default", *DEVICE1), "not shared with device1");
    assert!(shared(&m, "default", *DEVICE2), "not shared with device2");

    let closed = protocol::Connection::closed(&*conn2);
    assert!(
        !matches!(closed.try_recv(), Err(go::chan::TryRecvError::Disconnected)),
        "conn already closed"
    );

    if let Err(err) = wcfg.remove_device(*DEVICE2) {
        panic!("{}", err);
    }

    std::thread::sleep(Duration::from_millis(100)); // Committer notification happens in a separate routine

    let fcfg = m.cfg.folder("default").expect("default folder missing");
    assert!(fcfg.shared_with(*DEVICE1), "not shared with device1");
    assert!(!fcfg.shared_with(*DEVICE2), "shared with device2");
    for dev in &fcfg.devices {
        assert_ne!(dev.device_id, *DEVICE2, "still there");
    }

    let closed = protocol::Connection::closed(&*conn2);
    assert!(
        matches!(closed.try_recv(), Err(go::chan::TryRecvError::Disconnected)),
        "connection not closed"
    );

    assert!(
        !wcfg.devices().contains_key(&*DEVICE2),
        "device still in config"
    );

    let st = m.mut_.read();
    assert!(
        !st.device_conn_ids.contains_key(&*DEVICE2),
        "conn not missing"
    );
    assert!(
        !st.hello_messages.contains_key(&*DEVICE2),
        "hello not missing"
    );
    assert!(
        !st.device_downloads.contains_key(&*DEVICE2),
        "downloads not missing"
    );
}

#[test]
fn test_issue3804() {
    let t = T::new();
    let m = setup_model(&t, DEFAULTS.default_cfg_wrapper.clone());
    go::defer!(cleanup_model(&m));

    // Subdirs ending in slash should be accepted

    if let Err(err) = m.scan_folder_subdirs("default", &["baz/".to_string(), "foo".to_string()]) {
        panic!("Unexpected error: {}", err);
    }
}

#[test]
fn test_issue3829() {
    let t = T::new();
    let m = setup_model(&t, DEFAULTS.default_cfg_wrapper.clone());
    go::defer!(cleanup_model(&m));

    // Empty subdirs should be accepted

    if let Err(err) = m.scan_folder_subdirs("default", &[String::new()]) {
        panic!("Unexpected error: {}", err);
    }
}

/// TestIssue4573 tests that contents of an unavailable dir aren't marked deleted
#[test]
fn test_issue4573() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let test_fs = fcfg.filesystem(&[]);
    let _rm = remove_all_later(&test_fs.uri());

    must(test_fs.mkdir_all("inaccessible", fs::FileMode(0o755)));
    let chmod_fs = test_fs.clone();
    go::defer!(let _ = chmod_fs.chmod("inaccessible", fs::FileMode(0o777)));

    let file = go::filepath::join(&["inaccessible", "a"]);
    let fd = must_v(test_fs.create(&file));
    let _ = fd.close();

    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));

    must(test_fs.chmod("inaccessible", fs::FileMode(0o000)));

    let _ = m.scan_folder("default");

    let file = m
        .test_current_folder_file("default", &file)
        .expect("File missing in db");
    assert!(
        !file.deleted,
        "Inaccessible file has been marked as deleted."
    );
}

/// TestInternalScan checks whether various fs operations are correctly represented
/// in the db after scanning.
#[test]
fn test_internal_scan() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let test_fs = fcfg.filesystem(&[]);
    let _rm = remove_all_later(&test_fs.uri());

    type Cond = fn(&FileInfo) -> bool;
    let mut test_cases: HashMap<String, Cond> = HashMap::new();
    test_cases.insert("removeDir".to_string(), |f| !f.deleted);
    test_cases.insert("dirToFile".to_string(), |f| f.deleted || f.is_directory());

    let base_dirs = ["dirToFile", "removeDir"];
    for dir in base_dirs {
        let sub = go::filepath::join(&[dir, "subDir"]);
        for dir in [dir, sub.as_str()] {
            if let Err(err) = test_fs.mkdir_all(dir, fs::FileMode(0o775)) {
                panic!("{}: {}", dir, err);
            }
        }
        test_cases.insert(sub.clone(), |f| !f.deleted);
        for dir in [dir, sub.as_str()] {
            let file = go::filepath::join(&[dir, "a"]);
            let fd = must_v(test_fs.create(&file));
            let _ = fd.close();
            test_cases.insert(file, |f| !f.deleted);
        }
    }

    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));

    for dir in base_dirs {
        must(test_fs.remove_all(dir));
    }

    let fd = must_v(test_fs.create("dirToFile"));
    let _ = fd.close();

    let _ = m.scan_folder("default");

    for (path, cond) in &test_cases {
        let f = m
            .test_current_folder_file("default", path)
            .unwrap_or_else(|| panic!("{path} missing in db"));
        assert!(!cond(&f), "Incorrect db entry for {path}");
    }
}

#[test]
fn test_custom_marker_name() {
    let t = T::new();
    let mut fcfg = crate::testutils_test::new_folder_config();
    fcfg.id = "default".to_string();
    fcfg.rescan_interval_s = 1;
    fcfg.marker_name = "myfile".to_string();
    let (cfg, cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        folders: vec![fcfg.clone()],
        devices: vec![dev(*DEVICE1)],
        ..Default::default()
    });
    go::defer!(cancel.cancel());

    let ffs = fcfg.filesystem(&[]);

    let m = new_test_model(&t, cfg, *MY_ID, Vec::new());

    let _ = m.sdb.update(
        "default",
        protocol::LOCAL_DEVICE_ID,
        &[FileInfo {
            name: "dummyfile".to_string(),
            ..Default::default()
        }],
        &[],
    );

    must(ffs.remove(config::DEFAULT_MARKER_NAME));

    let sub = m.ev_logger.subscribe(events::STATE_CHANGED);
    go::defer!(sub.unsubscribe());
    m.serve_background();
    go::defer!(cleanup_model(&m));

    wait_for_state(&sub, "default", &config::ERR_MARKER_MISSING.error());

    if let Ok(fd) = ffs.create("myfile") {
        let _ = fd.close();
    }

    wait_for_state(&sub, "default", "");
}

#[test]
fn test_remove_dir_with_content() {
    let t = T::new();
    let (m, conn, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let _ = tfs.mkdir_all("dirwith", fs::FileMode(0o755));
    let content = go::filepath::join(&["dirwith", "content"]);
    let fd = must_v(tfs.create(&content));
    let _ = fd.close();

    must(m.scan_folder(&fcfg.id));

    let mut dir = m
        .test_current_folder_file(&fcfg.id, "dirwith")
        .expect("Can't get dir \"dirwith\" after initial scan");
    dir.deleted = true;
    dir.version = dir.version.update(DEVICE1.short()).update(DEVICE1.short());

    let mut file = m
        .test_current_folder_file(&fcfg.id, &content)
        .unwrap_or_else(|| panic!("Can't get file \"{content}\" after initial scan"));
    file.deleted = true;
    file.version = file.version.update(DEVICE1.short()).update(DEVICE1.short());

    must(m.index_update(
        &as_conn(&conn),
        protocol::IndexUpdate {
            folder: fcfg.id.clone(),
            files: vec![dir, file],
            ..Default::default()
        },
    ));

    // Is there something we could trigger on instead of just waiting?
    let timeout = go::time::Timer::new(Duration::from_secs(5));
    loop {
        let dir = m
            .test_current_folder_file(&fcfg.id, "dirwith")
            .expect("Can't get dir \"dirwith\" after index update");
        let file = m
            .test_current_folder_file(&fcfg.id, &content)
            .unwrap_or_else(|| panic!("Can't get file \"{content}\" after index update"));
        if dir.deleted && file.deleted {
            return;
        }

        go::chan::select! {
            recv(timeout.c()) -> _ => {
                if !dir.deleted && !file.deleted {
                    panic!("Neither the dir nor its content was deleted before timing out.");
                } else if !dir.deleted {
                    panic!("The dir was not deleted before timing out.");
                } else {
                    panic!("The content of the dir was not deleted before timing out.");
                }
            }
            default => {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

#[test]
fn test_issue4475() {
    let t = T::new();
    let (m, conn, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model(&m));
    let test_fs = fcfg.filesystem(&[]);

    // Scenario: Dir is deleted locally and before syncing/index exchange
    // happens, a file is create in that dir on the remote.
    // This should result in the directory being recreated and added to the
    // db locally.

    must(test_fs.mkdir_all("delDir", fs::FileMode(0o755)));

    let _ = m.scan_folder("default");

    assert!(shared(&m, "default", *DEVICE1), "not shared with device1");

    let file_name = go::filepath::join(&["delDir", "file"]);
    conn.add_file(&file_name, 0o644, protocol::FILE_INFO_TYPE_FILE, &[]);
    conn.send_index_update();

    // Is there something we could trigger on instead of just waiting?
    let timeout = go::time::Timer::new(Duration::from_secs(5));
    let mut created = false;
    loop {
        if !created {
            if m.test_current_folder_file("default", &file_name).is_some() {
                created = true;
            }
        } else {
            let dir = m
                .test_current_folder_file("default", "delDir")
                .expect("can't get dir from db");
            if !dir.deleted {
                return;
            }
        }

        go::chan::select! {
            recv(timeout.c()) -> _ => {
                if created {
                    panic!("Timed out before file from remote was created");
                } else {
                    panic!("Timed out before directory was resurrected in db");
                }
            }
            default => {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

#[test]
#[ignore = "incompatible with fakefs"]
fn test_version_restore() {
    let t = T::new();

    // We create a bunch of files which we restore
    // In each file, we write the filename as the content
    // We verify that the content matches at the expected filenames
    // after the restore operation.

    let mut fcfg = new_folder_configuration(
        &*DEFAULTS.default_cfg_wrapper,
        "default",
        "default",
        config::FILESYSTEM_TYPE_FAKE,
        &rand::string(32),
    );
    fcfg.versioning.r#type = "simple".to_string();
    fcfg.fs_watcher_enabled = false;
    let filesystem = fcfg.filesystem(&[]);

    let raw_config = config::Configuration {
        version: config::CURRENT_VERSION,
        folders: vec![fcfg],
        ..Default::default()
    };
    let (cfg, cancel) = new_config_wrapper(raw_config);
    go::defer!(cancel.cancel());

    let m = setup_model(&t, cfg);
    go::defer!(cleanup_model(&m));
    let _ = m.scan_folder("default");

    let sentinel = must_v(go::time::parse_in_location(
        versioner::TIME_FORMAT,
        "20180101-010101",
        go::time::LOCAL,
    ));

    for file in [
        // Versions directory
        ".stversions/file~20171210-040404.txt", // will be restored
        ".stversions/existing~20171210-040404", // exists, should expect to be archived.
        ".stversions/something~20171210-040404", // will become directory, hence error
        ".stversions/dir/file~20171210-040404.txt",
        ".stversions/dir/file~20171210-040405.txt",
        ".stversions/dir/file~20171210-040406.txt",
        ".stversions/very/very/deep/one~20171210-040406.txt", // lives deep down, no directory exists.
        ".stversions/dir/existing~20171210-040406.txt", // exists, should expect to be archived.
        ".stversions/dir/cat", // untagged which was used by trashcan, supported
        // "file.txt" will be restored
        "existing",
        "something/file", // Becomes directory
        "dir/file.txt",
        "dir/existing.txt",
    ] {
        let dir = go::filepath::dir(file);
        must(filesystem.mkdir_all(&dir, fs::FileMode(0o755)));
        let fd = must_v(filesystem.create(file));
        must(fd.write(file.as_bytes()).map(|_| ()));
        must(fd.close());
        must(filesystem.chtimes(file, sentinel, sentinel));
    }

    let versions = must_v(m.get_folder_versions("default"));
    let mut expected_versions: HashMap<&str, usize> = HashMap::from([
        ("file.txt", 1),
        ("existing", 1),
        ("something", 1),
        ("dir/file.txt", 3),
        ("dir/existing.txt", 1),
        ("very/very/deep/one.txt", 1),
        ("dir/cat", 1),
    ]);
    for (name, vers) in &versions {
        let cnt = expected_versions.get(name.as_str()).copied();
        assert!(cnt.is_some(), "unexpected {name}");
        assert_eq!(Some(vers.len()), cnt, "{name}: {cnt:?} != {}", vers.len());
        // Delete, so we can check if we didn't hit something we expect afterwards.
        expected_versions.remove(name.as_str());
    }

    assert!(
        expected_versions.is_empty(),
        "not found expected {:?}",
        expected_versions.keys()
    );

    // Restoring non existing folder fails.
    assert!(
        m.restore_folder_versions("does not exist", &HashMap::new())
            .is_err(),
        "expected an error"
    );

    let make_time = |s: &str| -> go::time::Time {
        must_v(go::time::parse_in_location(
            versioner::TIME_FORMAT,
            s,
            go::time::LOCAL,
        ))
        .truncate(Duration::from_secs(1))
    };

    let mut restore: HashMap<String, go::time::Time> = HashMap::from([
        ("file.txt".to_string(), make_time("20171210-040404")),
        ("existing".to_string(), make_time("20171210-040404")),
        ("something".to_string(), make_time("20171210-040404")),
        ("dir/file.txt".to_string(), make_time("20171210-040406")),
        ("dir/existing.txt".to_string(), make_time("20171210-040406")),
        (
            "very/very/deep/one.txt".to_string(),
            make_time("20171210-040406"),
        ),
    ]);

    let before_restore = go::time::now().truncate(Duration::from_secs(1));

    let ferr = must_v(m.restore_folder_versions("default", &restore));

    match ferr.get("something") {
        Some(err) if ferr.len() <= 1 && go::errors::is(err, &versioner::ERR_DIRECTORY) => {}
        _ => panic!("incorrect error or count: {} {:?}", ferr.len(), ferr),
    }

    // Failed items are not expected to be restored.
    // Remove them from expectations
    for name in ferr.keys() {
        restore.remove(name);
    }

    // Check that content of files matches to the version they've been restored.
    for (file, version) in &restore {
        let tag = version
            .in_location(go::time::LOCAL)
            .truncate(Duration::from_secs(1))
            .format(versioner::TIME_FORMAT);
        let tagged_name = go::filepath::join(&[
            versioner::DEFAULT_PATH,
            &versioner::tag_filename(file, &tag),
        ]);
        let fd = must_v(filesystem.open(file));
        let content = read_all(&*fd);
        let _ = fd.close();
        assert_eq!(
            content,
            tagged_name.as_bytes(),
            "{file}: {} != {tagged_name}",
            String::from_utf8_lossy(&content)
        );
    }

    // Simple versioner uses now for timestamp generation, so we can check
    // if existing stuff was correctly archived as we restored (oppose to deleteD), and version time as after beforeRestore
    let mut expect_archived: std::collections::HashSet<&str> =
        ["existing", "dir/file.txt", "dir/existing.txt"]
            .into_iter()
            .collect();

    let all_file_versions = must_v(m.get_folder_versions("default"));
    for (file, versions) in &all_file_versions {
        let key = file.as_str();
        for version in versions {
            if version.version_time.equal(&before_restore)
                || version.version_time.after(&before_restore)
            {
                let fd = must_v(filesystem.open(&format!(
                    "{}/{}",
                    versioner::DEFAULT_PATH,
                    versioner::tag_filename(
                        file,
                        &version.version_time.format(versioner::TIME_FORMAT)
                    )
                )));
                let content = read_all(&*fd);
                let _ = fd.close();
                // Even if they are at the archived path, content should have the non
                // archived name.
                assert_eq!(
                    content,
                    file.as_bytes(),
                    "{file} ({}): {} != {file}",
                    fd.name(),
                    String::from_utf8_lossy(&content)
                );
                assert!(
                    expect_archived.contains(key),
                    "unexpected archived file with future timestamp {file} {}",
                    version.version_time
                );
                expect_archived.remove(key);
            }
        }
    }

    assert!(
        expect_archived.is_empty(),
        "missed some archived files {expect_archived:?}"
    );
}

/// Go's io.ReadAll on a filesystem file.
fn read_all(fd: &dyn fs::File) -> Vec<u8> {
    use std::io::Read;
    let mut content = Vec::new();
    let mut r = fd;
    if let Err(err) = r.read_to_end(&mut content) {
        panic!("{}", err);
    }
    content
}

#[test]
fn test_paused_folders() {
    let t = T::new();
    // Create a separate wrapper not to pollute other tests.
    let (wrapper, cancel) = new_config_wrapper(DEFAULTS.default_cfg_wrapper.raw_copy());
    go::defer!(cancel.cancel());
    let m = setup_model(&t, wrapper.clone());
    go::defer!(cleanup_model(&m));

    must(m.scan_folder("default"));

    let mut paused_config = wrapper.raw_copy();
    paused_config.folders[0].paused = true;
    replace(&*wrapper, paused_config);

    match m.scan_folder("default") {
        Err(err) if err == *crate::ERR_FOLDER_PAUSED => {}
        res => panic!("Expected folder paused error, received: {res:?}"),
    }

    match m.scan_folder("nonexistent") {
        Err(err) if err == *crate::ERR_FOLDER_MISSING => {}
        res => panic!("Expected missing folder error, received: {res:?}"),
    }
}

#[test]
fn test_issue4094() {
    let t = T::new();
    // Create a separate wrapper not to pollute other tests.
    let (wrapper, cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        ..Default::default()
    });
    go::defer!(cancel.cancel());
    let m = new_test_model(&t, wrapper.clone(), *MY_ID, Vec::new());
    m.serve_background();
    go::defer!(cleanup_model(&m));

    // Force the model to wire itself and add the folders
    let folder_path = "nonexistent";
    let mut cfg = DEFAULTS.default_cfg_wrapper.raw_copy();
    let fcfg = config::FolderConfiguration {
        paused: true,
        ..folder_cfg("folder1", folder_path, &[fdev(*DEVICE1)])
    };
    cfg.folders = vec![fcfg.clone()];
    replace(&*wrapper, cfg);

    if let Err(err) = m.set_ignores(&fcfg.id, &["foo".to_string()]) {
        panic!("failed setting ignores: {}", err);
    }

    let (lines, _, err) = m.load_ignores(&fcfg.id);
    assert!(
        err.is_none() && lines == ["foo"],
        "paused folder ignores: {lines:?}, {err:?}"
    );
}

#[test]
fn test_issue4903() {
    let t = T::new();
    let (wrapper, cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        ..Default::default()
    });
    go::defer!(cancel.cancel());
    let m = setup_model(&t, wrapper.clone());
    go::defer!(cleanup_model(&m));

    // Force the model to wire itself and add the folders
    let folder_path = "nonexistent";
    let mut cfg = DEFAULTS.default_cfg_wrapper.raw_copy();
    let fcfg = config::FolderConfiguration {
        id: "folder1".to_string(),
        path: folder_path.to_string(),
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        paused: true,
        devices: vec![fdev(*DEVICE1)],
        ..Default::default()
    };
    cfg.folders = vec![fcfg.clone()];
    replace(&*wrapper, cfg);

    match fcfg.check_path() {
        Err(err) if err == *config::ERR_PATH_MISSING => {}
        res => panic!("expected path missing error, got: {res:?}"),
    }

    match fcfg.filesystem(&[]).lstat(".") {
        Err(err) if fs::is_not_exist(&err) => {}
        res => panic!("Expected missing path error, got: {:?}", res.map(|_| ())),
    }
}

#[test]
fn test_issue5002() {
    let t = T::new();
    // recheckFile should not panic when given an index equal to the number of blocks

    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let ffs = fcfg.filesystem(&[]);

    let fd = must_v(ffs.create("foo"));
    must(fd.write(b"foobar").map(|_| ()));
    let _ = fd.close();

    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));

    must(m.scan_folder("default"));

    let file = m
        .test_current_folder_file("default", "foo")
        .expect("test file should exist");
    let block_size = file.block_size() as i32;

    m.recheck_file(
        protocol::LOCAL_DEVICE_ID,
        "default",
        "foo",
        file.size - i64::from(block_size),
        &[1, 2, 3, 4],
    );
    m.recheck_file(
        protocol::LOCAL_DEVICE_ID,
        "default",
        "foo",
        file.size,
        &[1, 2, 3, 4],
    ); // panic
    m.recheck_file(
        protocol::LOCAL_DEVICE_ID,
        "default",
        "foo",
        file.size + i64::from(block_size),
        &[1, 2, 3, 4],
    );
}

#[test]
fn test_parent_of_unignored() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let ffs = fcfg.filesystem(&[]);

    must(ffs.mkdir("bar", fs::FileMode(0o755)));
    must(ffs.mkdir("baz", fs::FileMode(0o755)));
    must(ffs.mkdir("baz/quux", fs::FileMode(0o755)));

    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));

    let _ = m.set_ignores("default", &["!quux".to_string(), "*".to_string()]);
    let _ = m.scan_folder("default");

    let bar = m
        .test_current_folder_file("default", "bar")
        .expect("Directory \"bar\" missing in db");
    assert!(bar.is_ignored(), "Directory \"bar\" is not ignored");

    let baz = m
        .test_current_folder_file("default", "baz")
        .expect("Directory \"baz\" missing in db");
    assert!(!baz.is_ignored(), "Directory \"baz\" is ignored");
}

/// TestFolderRestartZombies reproduces issue 5233, where multiple concurrent folder
/// restarts would leave more than one folder runner alive.
#[test]
fn test_folder_restart_zombies() {
    let t = T::new();
    let (wrapper, cancel) = new_config_wrapper(DEFAULTS.default_cfg.copy());
    go::defer!(cancel.cancel());

    let waiter = must_v(wrapper.modify(Box::new(|cfg: &mut config::Configuration| {
        cfg.options.raw_max_folder_concurrency = -1;
        let (_, i) = cfg.folder("default").expect("default folder");
        cfg.folders[i].filesystem_type = config::FILESYSTEM_TYPE_FAKE;
    })));
    waiter.wait();
    let folder_cfg = wrapper.folder("default").unwrap_or_default();

    let m = setup_model(&t, wrapper.clone());
    go::defer!(cleanup_model(&m));

    // Make sure the folder is up and running, because we want to count it.
    let _ = m.scan_folder("default");

    // Check how many running folders we have running before the test.
    let r = m.folders_running.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(r, 1, "Expected one running folder, not {r}");

    // Run a few parallel configuration changers for one second. Each waits
    // for the commit to complete, but there are many of them.
    let wg = WaitGroup::new();
    for _ in 0..25 {
        let wrapper = wrapper.clone();
        let folder_cfg = folder_cfg.clone();
        wg.go("config changer", move || {
            let t0 = std::time::Instant::now();
            while t0.elapsed() < Duration::from_secs(1) {
                let mut fcfg = folder_cfg.copy();
                fcfg.max_conflicts = rand::int63(); // safe change that should cause a folder restart
                crate::testutils_test::set_folder(&*wrapper, fcfg);
            }
        });
    }

    // Wait for the above to complete and check how many folders we have
    // running now. It should not have increased.
    wg.wait();
    // Make sure the folder is up and running, because we want to count it.
    let _ = m.scan_folder("default");
    let r = m.folders_running.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(r, 1, "Expected one running folder, not {r}");
}

#[test]
fn test_request_limit() {
    let t = T::new();
    let (wrapper, fcfg) = new_default_cfg_wrapper(&t);
    let ffs = fcfg.filesystem(&[]);

    let file = "tmpfile";
    let fd = must_v(ffs.create(file));
    let _ = fd.close();
    let waiter = must_v(wrapper.modify(Box::new(|cfg: &mut config::Configuration| {
        let (_, i) = cfg.device(*DEVICE1).expect("device1");
        cfg.devices[i].max_request_kib = 1;
    })));
    waiter.wait();
    let (m, conn) = crate::testutils_test::setup_model_with_connection_from_wrapper(&t, wrapper);
    go::defer!(cleanup_model(&m));
    let _ = m.scan_folder("default");

    let empty_hash = sha256(&[]);
    let bef_req = std::time::Instant::now();
    let first = match m.request(&as_conn(&conn), request("default", file, 2000, &empty_hash)) {
        Ok(first) => first,
        Err(err) => panic!("First request failed: {}", err),
    };
    let req_dur = bef_req.elapsed();
    let (returned_tx, returned) = go::chan::bounded::<Result<(), String>>(1);
    {
        let m = m.clone();
        let conn = conn.clone();
        let empty_hash = empty_hash.clone();
        std::thread::spawn(move || {
            match m.request(&as_conn(&conn), request("default", file, 2000, &empty_hash)) {
                Ok(second) => {
                    let _ = returned_tx.send(Ok(()));
                    second.close();
                }
                Err(err) => {
                    let _ = returned_tx.send(Err(format!("Second request failed: {err}")));
                }
            }
        });
    }
    std::thread::sleep(10 * req_dur);
    go::chan::select! {
        recv(returned) -> _ => panic!("Second request returned before first was done"),
        default => {}
    }
    first.close();
    go::chan::select! {
        recv(returned) -> res => {
            if let Ok(Err(err)) = res {
                panic!("{err}");
            }
        }
        recv(go::chan::after(Duration::from_secs(1))) -> _ => {
            panic!("Second request did not return after first was done");
        }
    }
}

/// Go's testutil.BlockingRW as the test uses it (a zero value, whose nil
/// channel blocks forever).
struct BlockingRW;

impl std::io::Read for BlockingRW {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        let _ = go::chan::never::<()>().recv();
        Err(std::io::Error::other("closed"))
    }
}

/// Go's testutil.NoopRW.
struct NoopRW;

impl std::io::Write for NoopRW {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Go's testutil.NoopCloser.
struct NoopCloser;

impl protocol::Closer for NoopCloser {
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// TestConnCloseOnRestart checks that there is no deadlock when calling Close
/// on a protocol connection that has a blocking reader (blocking writer can't
/// be done as the test requires clusterconfigs to go through).
#[test]
fn test_conn_close_on_restart() {
    let t = T::new();
    let old_close_timeout = protocol::close_timeout();
    protocol::set_close_timeout(Duration::from_millis(100));
    go::defer!(protocol::set_close_timeout(old_close_timeout));

    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, w.clone());
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    let ci = Arc::new(protocol::mocks::ConnectionInfo::default());
    ci.connection_id_returns(rand::string(16));
    let proto_model: Arc<dyn protocol::Model> = m.model.clone();
    m.add_connection(
        protocol::new_connection(
            *DEVICE1,
            Box::new(BlockingRW),
            Box::new(NoopRW),
            Box::new(NoopCloser),
            proto_model,
            ci,
            protocol::COMPRESSION_NEVER,
            m.key_gen.clone(),
            &[],
        ),
        Hello::default(),
    );
    let closed = {
        let st = m.mut_.read();
        assert_eq!(
            st.closed.len(),
            1,
            "Expected just one conn (len(m.closed) == {})",
            st.closed.len()
        );
        st.closed
            .values()
            .next()
            .cloned()
            .expect("one closed signal")
    };

    let waiter = must_v(w.remove_device(*DEVICE1));
    let (done_tx, done) = go::chan::bounded::<()>(0);
    std::thread::spawn(move || {
        waiter.wait();
        drop(done_tx);
    });
    go::chan::select! {
        recv(done) -> _ => {}
        recv(go::chan::after(Duration::from_secs(5))) -> _ => panic!("Timed out before config took effect"),
    }
    go::chan::select! {
        recv(closed.chan()) -> _ => {}
        recv(go::chan::after(Duration::from_secs(5))) -> _ => panic!("Timed out before connection was closed"),
    }
}

#[test]
fn test_mod_time_window() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let mut tfs = ModtimeTruncatingFS {
        trunc: Duration::ZERO,
        filesystem: fcfg.filesystem(&[]),
    };
    // fcfg.RawModTimeWindowS = 2
    crate::testutils_test::set_folder(&*w, fcfg);
    let m = setup_model(&t, w);
    let tfs_uri = fs::Filesystem::uri(&tfs);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs_uri));

    let name = "foo";

    let fd = must_v(fs::Filesystem::create(&tfs, name));
    let stat = must_v(fd.stat());
    let mod_time = stat.mod_time();
    let _ = fd.close();

    m.scan_folders();

    // Get current version

    let fi = m
        .test_current_folder_file("default", name)
        .expect("File missing");
    let v = fi.version;

    // Change the filesystem to only return modtimes to the closest two
    // seconds, like FAT.

    tfs.trunc = Duration::from_secs(2);

    // Scan again

    m.scan_folders();

    // No change due to within window

    let fi = m
        .test_current_folder_file("default", name)
        .unwrap_or_default();
    assert!(
        fi.version.equal(&v),
        "Got version {:?}, expected {:?}",
        fi.version,
        v
    );

    // Update to be outside window

    must(fs::Filesystem::chtimes(
        &tfs,
        name,
        go::time::now(),
        mod_time.add(Duration::from_secs(2)),
    ));

    m.scan_folders();

    // Version should have updated

    let fi = m
        .test_current_folder_file("default", name)
        .unwrap_or_default();
    assert_eq!(
        fi.version.compare(&v),
        protocol::Greater,
        "Got result {:?}, expected {:?}",
        fi.version.compare(&v),
        protocol::Greater
    );
}

/// The closed signal of the model's only connection.
fn only_closed(m: &TestModel) -> Option<Arc<go::sync::Done>> {
    m.mut_.read().closed.values().last().cloned()
}

#[test]
fn test_device_pause() {
    let t = T::new();
    let (m, _, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    let sub = m.ev_logger.subscribe(events::DEVICE_PAUSED);
    go::defer!(sub.unsubscribe());

    let closed = only_closed(&m).expect("a connection");

    crate::testutils_test::pause_device(&*m.cfg, *DEVICE1, true);

    let timeout = go::time::Timer::new(Duration::from_secs(5));
    go::chan::select! {
        recv(sub.c()) -> _ => {
            go::chan::select! {
                recv(closed.chan()) -> _ => {}
                recv(timeout.c()) -> _ => panic!("Timed out before connection was closed"),
            }
        }
        recv(timeout.c()) -> _ => panic!("Timed out before device was paused"),
    }
}

#[test]
fn test_device_was_seen() {
    let t = T::new();
    let (m, _, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    m.device_was_seen(*DEVICE1);

    let stats = match m.device_statistics() {
        Ok(stats) => stats,
        Err(err) => panic!("Unexpected error: {}", err),
    };
    let entry = stats.get(&*DEVICE1).cloned().unwrap_or_default();
    assert!(
        go::time::since(entry.last_seen) <= Duration::from_secs(1),
        "device should have been seen now"
    );
}

#[test]
fn test_new_limited_request_response() {
    use protocol::RequestResponse as _;

    let l0 = semaphore::new(0);
    let l1 = semaphore::new(1024);
    let l2: Option<Arc<semaphore::Semaphore>> = None;

    // Should take 500 bytes from any non-unlimited non-nil limiters.
    let res = crate::new_limited_request_response(500, vec![Some(l0), Some(l1.clone()), l2]);

    assert_eq!(
        l1.available(),
        1024 - 500,
        "should have taken bytes from limited limiter"
    );

    // Closing the result should return the bytes.
    res.close();

    // Try to take 1024 bytes to make sure the bytes were returned.
    let (done_tx, done) = go::chan::bounded::<()>(0);
    std::thread::spawn(move || {
        l1.take(1024);
        drop(done_tx);
    });
    go::chan::select! {
        recv(done) -> _ => {}
        recv(go::chan::after(Duration::from_secs(1))) -> _ => panic!("Bytes weren't returned in a timely fashion"),
    }
}

#[test]
fn test_summary_paused_no_error() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    crate::testutils_test::pause_folder(&*wcfg, &fcfg.id, true);
    let m = setup_model(&t, wcfg.clone());
    go::defer!(cleanup_model(&m));

    let fss =
        crate::new_folder_summary_service(wcfg, as_model(&m), *MY_ID, events::NOOP_LOGGER.clone());
    if let Err(err) = fss.summary(&fcfg.id) {
        panic!(
            "Expected no error getting a summary for a paused folder: {}",
            err
        );
    }
}

#[test]
fn test_folder_api_errors() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    crate::testutils_test::pause_folder(&*wcfg, &fcfg.id, true);
    let m = setup_model(&t, wcfg);
    go::defer!(cleanup_model(&m));

    type Method<'a> = Box<dyn Fn(&str) -> Result<(), Error> + 'a>;
    let methods: Vec<Method<'_>> = vec![
        Box::new(|folder| m.scan_folder(folder)),
        Box::new(|folder| m.scan_folder_subdirs(folder, &[])),
        Box::new(|folder| m.get_folder_versions(folder).map(|_| ())),
        Box::new(|folder| {
            m.restore_folder_versions(folder, &HashMap::new())
                .map(|_| ())
        }),
    ];

    for (i, method) in methods.iter().enumerate() {
        let err = method(&fcfg.id).err();
        assert!(
            err.as_ref() == Some(&*crate::ERR_FOLDER_PAUSED),
            "Expected \"{}\", got \"{:?}\" (method no {i})",
            *crate::ERR_FOLDER_PAUSED,
            err
        );
        let err = method("notexisting").err();
        assert!(
            err.as_ref() == Some(&*crate::ERR_FOLDER_MISSING),
            "Expected \"{}\", got \"{:?}\" (method no {i})",
            *crate::ERR_FOLDER_MISSING,
            err
        );
    }
}

#[test]
fn test_rename_sequence_order() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, wcfg);
    go::defer!(cleanup_model(&m));

    let num_files = 20;

    let ffs = fcfg.filesystem(&[]);
    for i in 0..num_files {
        let v = format!("{i}");
        write_file(&ffs, &v, v.as_bytes());
    }

    m.scan_folders();

    let count = count_iterator(m.local_files("default", protocol::LOCAL_DEVICE_ID));
    assert_eq!(count, num_files, "Unexpected count: {count} != {num_files}");

    // Modify all the files other than the rename sources, whose content we
    // keep intact so the renamed copies still match by block hash.
    for i in 0..num_files {
        if i == 3 || i == 16 {
            continue;
        }
        let v = format!("{i}");
        write_file(&ffs, &v, format!("{v}-new").as_bytes());
    }
    // Rename to previously unseen names. Renaming onto an existing name is
    // treated as an in-place update rather than a rename, since rename
    // detection only runs for files that are new on disk.
    must(ffs.rename("3", "20"));
    must(ffs.rename("16", "21"));

    // Scan
    m.scan_folders();

    let mut first_expected_sequence = 0i64;
    let mut second_expected_sequence = 0i64;
    let mut failed = false;
    let (it, err_fn) = m.local_files_sequenced("default", protocol::LOCAL_DEVICE_ID, 0);
    it(&mut |i: FileInfo| {
        println!("{i:?}");
        if i.file_name() == "20" {
            first_expected_sequence = i.sequence_no() + 1;
        }
        if i.file_name() == "21" {
            second_expected_sequence = i.sequence_no() + 1;
        }
        if i.file_name() == "3" {
            failed = i.sequence_no() != first_expected_sequence || failed;
        }
        if i.file_name() == "16" {
            failed = i.sequence_no() != second_expected_sequence || failed;
        }
        true
    });
    must(err_fn());
    assert!(!failed);
}

#[test]
fn test_rename_same_file() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, wcfg);
    go::defer!(cleanup_model(&m));

    let ffs = fcfg.filesystem(&[]);
    write_file(&ffs, "file", b"file");

    m.scan_folders();

    let count = count_iterator(m.local_files("default", protocol::LOCAL_DEVICE_ID));
    assert_eq!(count, 1, "Unexpected count: {count} != 1");

    must(ffs.rename("file", "file1"));
    for to in ["file0", "file2", "file3", "file4"] {
        must(osutil::copy(
            fs::COPY_RANGE_METHOD_STANDARD,
            &*ffs,
            &*ffs,
            "file1",
            to,
        ));
    }

    m.scan_folders();

    let mut prev_seq = 0i64;
    let mut seen = false;
    let (it, err_fn) = m.local_files_sequenced("default", protocol::LOCAL_DEVICE_ID, 0);
    it(&mut |i: FileInfo| {
        assert!(
            i.sequence_no() > prev_seq,
            "non-increasing sequences: {} <= {}",
            i.sequence_no(),
            prev_seq
        );
        if i.file_name() == "file" {
            assert!(!seen, "already seen file");
            seen = true;
        }
        prev_seq = i.sequence_no();
        true
    });
    must(err_fn());
}

/// TestRenameBatchFlush verifies that rename detection works correctly when
/// a batch flush happens mid-scan. With enough files to exceed
/// MaxBatchSizeFiles the scan batch flushes at least once, clearing the
/// in-memory deleted-tracking map. After the flush the database itself
/// guards against reusing an already-consumed rename source. The fake
/// filesystem iterates in non-deterministic order, so the two rename pairs
/// may or may not straddle a flush boundary on any given run; with
/// 2*MaxBatchSizeFiles filler files the cross-flush case is hit roughly half
/// the time.
#[test]
fn test_rename_batch_flush() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, wcfg);
    go::defer!(cleanup_model(&m));

    let ffs = fcfg.filesystem(&[]);

    // Two source files with identical content so they share a blocks hash.
    let content = b"shared-content-for-rename-detection";
    write_file(&ffs, "src-a", content);
    write_file(&ffs, "src-b", content);

    m.scan_folders();

    // Delete the sources and create two new destinations with the same
    // content plus enough filler files to force at least one batch flush.
    must(ffs.remove("src-a"));
    must(ffs.remove("src-b"));
    write_file(&ffs, "dst-a", content);
    write_file(&ffs, "dst-b", content);
    for i in 0..crate::MAX_BATCH_SIZE_FILES * 2 {
        let name = format!("filler-{i:04}");
        write_file(&ffs, &name, name.as_bytes());
    }

    m.scan_folders();

    // Collect all files keyed by name.
    let mut files: HashMap<String, FileInfo> = HashMap::new();
    let (it, err_fn) = m.local_files_sequenced("default", protocol::LOCAL_DEVICE_ID, 0);
    it(&mut |fi: FileInfo| {
        files.insert(fi.file_name().to_string(), fi);
        true
    });
    must(err_fn());

    for name in ["src-a", "src-b"] {
        let fi = files
            .get(name)
            .unwrap_or_else(|| panic!("{name:?} not found in DB"));
        assert!(fi.is_deleted(), "{name:?} should be deleted");
    }

    for name in ["dst-a", "dst-b"] {
        let fi = files
            .get(name)
            .unwrap_or_else(|| panic!("{name:?} not found in DB"));
        assert!(!fi.is_deleted(), "{name:?} should not be deleted");
    }

    // When rename detection works the deleted source is appended to the
    // batch right after its destination, so their sequences are adjacent
    // (src.seq == dst.seq + 1). If detection failed the sources would
    // only be deleted in a later scan phase with much higher sequences.
    let dst_seqs: std::collections::HashSet<i64> =
        [files["dst-a"].sequence_no(), files["dst-b"].sequence_no()]
            .into_iter()
            .collect();
    for name in ["src-a", "src-b"] {
        let src_seq = files[name].sequence_no();
        assert!(
            dst_seqs.contains(&(src_seq - 1)),
            "deleted {name:?} (seq {src_seq}) not adjacent to a destination file; rename was not detected"
        );
    }
}

/// The names of the local files with the given blocks hash.
fn blocks_hash_paths(m: &TestModel, folder: &str, h: &[u8]) -> Vec<String> {
    let mut paths = Vec::new();
    let (it, err_fn) = m.all_for_blocks_hash(folder, h);
    itererr::zip(it, err_fn)(&mut |res| {
        match res {
            Ok(fi) => paths.push(fi.name),
            Err(err) => panic!("{}", err),
        }
        true
    });
    paths
}

#[test]
fn test_block_list_map() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, wcfg);
    go::defer!(cleanup_model(&m));

    let ffs = fcfg.filesystem(&[]);
    for name in ["one", "two", "three", "four", "five"] {
        write_file(&ffs, name, b"content");
    }

    m.scan_folders();

    let fi = must_v(m.current_folder_file("default", "one")).expect("failed to find existing file");

    let paths = blocks_hash_paths(&m, &fcfg.id, &fi.blocks_hash);

    let expected = ["one", "two", "three", "four", "five"];
    assert!(
        equal_strings_in_any_order(&paths, &expected),
        "expected {expected:?} got {paths:?}"
    );

    // Fudge the files around
    // Remove
    must(ffs.remove("one"));

    // Modify
    must(ffs.remove("two"));
    write_file(&ffs, "two", b"mew-content");

    // Rename
    must(ffs.rename("three", "new-three"));

    // Change type
    must(ffs.remove("four"));
    must(ffs.mkdir("four", fs::FileMode(0o644)));

    m.scan_folders();

    // Check we're left with 2 of the 5

    let paths = blocks_hash_paths(&m, &fcfg.id, &fi.blocks_hash);

    let expected = ["new-three", "five"];
    assert!(
        equal_strings_in_any_order(&paths, &expected),
        "expected {expected:?} got {paths:?}"
    );
}

#[test]
fn test_scan_rename_case_only() {
    let t = T::new();
    let (wcfg, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, wcfg);
    go::defer!(cleanup_model(&m));

    let ffs = fcfg.filesystem(&[]);
    let name = "foo";
    write_file(&ffs, name, b"contents");

    m.scan_folders();

    let mut found = false;
    let (it, err_fn) = m.local_files(&fcfg.id, protocol::LOCAL_DEVICE_ID);
    itererr::zip(it, err_fn)(&mut |res| {
        let i = res.unwrap_or_else(|err| panic!("{}", err));
        assert!(!found, "got more than one file");
        assert_eq!(
            i.file_name(),
            name,
            "got file {}, expected {}",
            i.file_name(),
            name
        );
        found = true;
        true
    });

    let upper = name.to_uppercase();
    must(ffs.rename(name, &upper));
    m.scan_folders();

    let mut found = false;
    let (it, err_fn) = m.local_files(&fcfg.id, protocol::LOCAL_DEVICE_ID);
    itererr::zip(it, err_fn)(&mut |res| {
        let i = res.unwrap_or_else(|err| panic!("{}", err));
        if i.file_name() == name {
            if i.is_deleted() {
                return true;
            }
            panic!("renamed file not deleted");
        }
        assert_eq!(
            i.file_name(),
            upper,
            "got file {}, expected {}",
            i.file_name(),
            upper
        );
        assert!(!found, "got more than the expected files");
        found = true;
        true
    });
}

#[test]
fn test_cluster_config_on_folder_add() {
    test_config_change_triggers_cluster_configs(false, true, None, &|wrapper| {
        let mut fcfg = crate::testutils_test::new_folder_config();
        fcfg.id = "second".to_string();
        fcfg.label = "second".to_string();
        fcfg.devices = vec![fdev_by(*DEVICE2, protocol::EMPTY_DEVICE_ID)];
        crate::testutils_test::set_folder(wrapper, fcfg);
    });
}

#[test]
fn test_cluster_config_on_folder_share() {
    test_config_change_triggers_cluster_configs(true, true, None, &|cfg| {
        let mut fcfg = cfg.folder_list()[0].clone();
        fcfg.devices = vec![fdev_by(*DEVICE2, protocol::EMPTY_DEVICE_ID)];
        crate::testutils_test::set_folder(cfg, fcfg);
    });
}

#[test]
fn test_cluster_config_on_folder_unshare() {
    test_config_change_triggers_cluster_configs(true, false, None, &|cfg| {
        let mut fcfg = cfg.folder_list()[0].clone();
        fcfg.devices = Vec::new();
        crate::testutils_test::set_folder(cfg, fcfg);
    });
}

#[test]
fn test_cluster_config_on_folder_remove() {
    test_config_change_triggers_cluster_configs(true, false, None, &|cfg| {
        let mut rcfg = cfg.raw_copy();
        rcfg.folders = Vec::new();
        replace(cfg, rcfg);
    });
}

#[test]
fn test_cluster_config_on_folder_pause() {
    test_config_change_triggers_cluster_configs(true, false, None, &|cfg| {
        crate::testutils_test::pause_folder(cfg, &cfg.folder_list()[0].id, true);
    });
}

#[test]
fn test_cluster_config_on_folder_unpause() {
    test_config_change_triggers_cluster_configs(
        true,
        false,
        Some(&|cfg| {
            crate::testutils_test::pause_folder(cfg, &cfg.folder_list()[0].id, true);
        }),
        &|cfg| {
            crate::testutils_test::pause_folder(cfg, &cfg.folder_list()[0].id, false);
        },
    );
}

#[test]
fn test_add_folder_completion() {
    let counts = |bytes: i64| db::Counts {
        bytes,
        ..Default::default()
    };

    // Empty folders are always 100% complete.
    let mut comp =
        crate::new_folder_completion(&counts(0), &counts(0), 0, crate::REMOTE_FOLDER_VALID);
    comp.add(&crate::new_folder_completion(
        &counts(0),
        &counts(0),
        0,
        crate::REMOTE_FOLDER_PAUSED,
    ));
    assert_eq!(comp.completion_pct, 100.0, "{}", comp.completion_pct);

    // Completion is of the whole
    let mut comp =
        crate::new_folder_completion(&counts(100), &counts(0), 0, crate::REMOTE_FOLDER_VALID); // 100% complete
    comp.add(&crate::new_folder_completion(
        &counts(400),
        &counts(50),
        0,
        crate::REMOTE_FOLDER_VALID,
    )); // 82.5% complete
    assert_eq!(comp.completion_pct, 90.0, "{}", comp.completion_pct); // 100 * (1 - 50/500)
}

#[test]
fn test_scan_deleted_ro_changed_on_sr() {
    let t = T::new();
    let (m, conn, mut fcfg) = setup_model_with_connection(&t);
    let ffs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &ffs.uri()));
    fcfg.r#type = config::FOLDER_TYPE_RECEIVE_ONLY;
    crate::testutils_test::set_folder(&*m.cfg, fcfg.clone());

    let name = "foo";

    write_file(&ffs, name, name.as_bytes());
    m.scan_folders();

    let mut file = m
        .test_current_folder_file(&fcfg.id, name)
        .expect("file missing in db");
    // A remote must have the file, otherwise the deletion below is
    // automatically resolved as not a ro-changed item.
    file.local_flags = protocol::FlagLocal(0); // clear as we're skipping the code path where it would otherwise be cleared naturally
    must(m.index_update(
        &as_conn(&conn),
        protocol::IndexUpdate {
            folder: fcfg.id.clone(),
            files: vec![file],
            ..Default::default()
        },
    ));

    must(ffs.remove(name));
    m.scan_folders();

    assert_eq!(
        must_v(m.receive_only_size(&fcfg.id)).deleted,
        1,
        "expected one receive only changed deleted item"
    );

    fcfg.r#type = config::FOLDER_TYPE_SEND_RECEIVE;
    crate::testutils_test::set_folder(&*m.cfg, fcfg.clone());
    m.scan_folders();

    assert_eq!(
        must_v(m.receive_only_size(&fcfg.id)).deleted,
        0,
        "expected no receive only changed deleted item"
    );
    assert_eq!(
        must_v(m.local_size(&fcfg.id, protocol::LOCAL_DEVICE_ID)).deleted,
        1,
        "expected one local deleted item"
    );
}

type WrapperFn<'a> = &'a dyn Fn(&dyn config::Wrapper);

#[track_caller]
fn test_config_change_triggers_cluster_configs(
    expect_first: bool,
    expect_second: bool,
    pre: Option<WrapperFn<'_>>,
    fn_: WrapperFn<'_>,
) {
    let t = T::new();
    let (wcfg, _) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, wcfg.clone());
    go::defer!(cleanup_model(&m));

    crate::testutils_test::set_device(
        &*wcfg,
        crate::testutils_test::new_device_configuration(
            &wcfg.default_device(),
            *DEVICE2,
            "device2",
        ),
    );

    if let Some(pre) = pre {
        pre(&*wcfg);
    }

    let (cc1_tx, cc1) = go::chan::bounded::<()>(1);
    let (cc2_tx, cc2) = go::chan::bounded::<()>(1);
    let fc1 = new_fake_connection(*DEVICE1, as_model(&m));
    fc1.connection.cluster_config_calls(move |_| {
        let _ = cc1_tx.send(());
    });
    let fc2 = new_fake_connection(*DEVICE2, as_model(&m));
    fc2.connection.cluster_config_calls(move |_| {
        let _ = cc2_tx.send(());
    });
    m.add_connection(as_conn(&fc1), Hello::default());
    m.add_connection(as_conn(&fc2), Hello::default());
    m.promote_connections();

    // Initial CCs
    let init_timeout = go::time::Timer::new(Duration::from_secs(1));
    go::defer!(init_timeout.stop(););
    go::chan::select! {
        recv(cc1) -> _ => {}
        recv(init_timeout.c()) -> _ => panic!("timed out waiting for initial CC from device1"),
    }
    go::chan::select! {
        recv(cc2) -> _ => {}
        recv(init_timeout.c()) -> _ => panic!("timed out waiting for initial CC from device2"),
    }

    println!("Applying config change");

    fn_(&*wcfg);

    let timeout = go::time::Timer::new(Duration::from_secs(1));
    if expect_first {
        go::chan::select! {
            recv(cc1) -> _ => {}
            recv(timeout.c()) -> _ => panic!("timed out before receiving cluste rconfig for first device"),
        }
    }
    if expect_second {
        go::chan::select! {
            recv(cc2) -> _ => {}
            recv(timeout.c()) -> _ => panic!("timed out before receiving cluste rconfig for second device"),
        }
    }
}

/// The end result of the tested scenario is that the global version entry has an
/// empty version vector and is not deleted, while everything is actually deleted.
/// That then causes these files to be considered as needed, while they are not.
/// https://github.com/syncthing/syncthing/issues/6961
#[test]
fn test_issue6961() {
    let t = T::new();
    let (wcfg, mut fcfg) = new_default_cfg_wrapper(&t);
    let tfs = fcfg.filesystem(&[]);
    fcfg.r#type = config::FOLDER_TYPE_RECEIVE_ONLY;
    fcfg.devices.push(fdev(*DEVICE2));
    let modified = fcfg.clone();
    let waiter = must_v(
        wcfg.modify(Box::new(move |cfg: &mut config::Configuration| {
            cfg.set_device(crate::testutils_test::new_device_configuration(
                &cfg.defaults.device,
                *DEVICE2,
                "device2",
            ));
            cfg.set_folder(modified);
        })),
    );
    waiter.wait();
    // Always recalc/repair when opening a fileset.
    let m = new_test_model(&t, wcfg.clone(), *MY_ID, Vec::new());
    m.serve_background();
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));
    let conn1 = add_fake_conn(&m, *DEVICE1, &fcfg.id);
    let conn2 = add_fake_conn(&m, *DEVICE2, &fcfg.id);
    m.scan_folders();

    let name = "foo";
    let version = Vector::default().update(DEVICE1.short());

    // Remote, valid and existing file
    must(m.index(
        &as_conn(&conn1),
        Index {
            folder: fcfg.id.clone(),
            files: vec![FileInfo {
                name: name.to_string(),
                version,
                sequence: 1,
                ..Default::default()
            }],
            ..Default::default()
        },
    ));
    // Remote, invalid (receive-only) and existing file
    must(m.index(
        &as_conn(&conn2),
        Index {
            folder: fcfg.id.clone(),
            files: vec![FileInfo {
                name: name.to_string(),
                local_flags: protocol::FLAG_LOCAL_REMOTE_INVALID,
                sequence: 1,
                ..Default::default()
            }],
            ..Default::default()
        },
    ));
    // Create a local file
    let fd = must_v(tfs.open_file(name, fs::OPT_CREATE, fs::FileMode(0o666)));
    let _ = fd.close();
    let info = must_v(tfs.lstat(name));
    println!("{}", info.mode());
    m.scan_folders();

    // Get rid of valid global
    let waiter = must_v(wcfg.remove_device(*DEVICE1));
    waiter.wait();

    // Delete the local file
    must(tfs.remove(name));
    m.scan_folders();

    // Drop the remote index, add some other file.
    must(m.index(
        &as_conn(&conn2),
        Index {
            folder: fcfg.id.clone(),
            files: vec![FileInfo {
                name: "bar".to_string(),
                local_flags: protocol::FLAG_LOCAL_REMOTE_INVALID,
                sequence: 1,
                ..Default::default()
            }],
            ..Default::default()
        },
    ));

    // Pause and unpause folder to create new db.FileSet and thus recalculate everything
    crate::testutils_test::pause_folder(&*wcfg, &fcfg.id, true);
    crate::testutils_test::pause_folder(&*wcfg, &fcfg.id, false);

    let comp = m.test_completion(*DEVICE2, &fcfg.id);
    assert_eq!(
        comp.need_deletes, 0,
        "Expected 0 needed deletes, got {}",
        comp.need_deletes
    );
    println!("{comp:?}");
}

#[test]
fn test_completion_empty_global() {
    let t = T::new();
    let (m, _, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    // Insert a local file
    let mut files = vec![FileInfo {
        name: "foo".to_string(),
        version: Vector::default().update(MY_ID.short()),
        sequence: 1,
        ..Default::default()
    }];
    must(
        m.sdb
            .update(&fcfg.id, protocol::LOCAL_DEVICE_ID, &files, &[]),
    );

    // A remote announces it deleted
    files[0].deleted = true;
    files[0].version = files[0].version.clone().update(DEVICE1.short());
    must(m.sdb.update(&fcfg.id, *DEVICE1, &files, &[]));

    // Our completion should be 95%
    let comp = m.test_completion(protocol::LOCAL_DEVICE_ID, &fcfg.id);
    assert_eq!(
        comp.completion_pct, 95.0,
        "Expected completion of 95%, got {}",
        comp.completion_pct
    );
}

#[test]
fn test_need_meta_after_index_reset() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    add_device2(&*w, fcfg.clone());
    let m = setup_model(&t, w);
    go::defer!(cleanup_model_and_remove_dir(&m, &fcfg.path));
    let conn1 = add_fake_conn(&m, *DEVICE1, &fcfg.id);
    let conn2 = add_fake_conn(&m, *DEVICE2, &fcfg.id);

    let mut seq = 1i64;
    let mut files = vec![FileInfo {
        name: "foo".to_string(),
        size: 10,
        version: Vector::default().update(DEVICE1.short()),
        sequence: seq,
        ..Default::default()
    }];
    let index = |files: &[FileInfo]| Index {
        folder: fcfg.id.clone(),
        files: files.to_vec(),
        ..Default::default()
    };
    let index_update = |files: &[FileInfo]| protocol::IndexUpdate {
        folder: fcfg.id.clone(),
        files: files.to_vec(),
        ..Default::default()
    };

    // Start with two remotes having one file, then both deleting it, then
    // only one adding it again.
    must(m.index(&as_conn(&conn1), index(&files)));
    must(m.index(&as_conn(&conn2), index(&files)));
    seq += 1;
    files[0].set_deleted(DEVICE2.short());
    files[0].sequence = seq;
    must(m.index_update(&as_conn(&conn1), index_update(&files)));
    must(m.index_update(&as_conn(&conn2), index_update(&files)));
    seq += 1;
    files[0].deleted = false;
    files[0].size = 20;
    files[0].version = files[0].version.clone().update(DEVICE1.short());
    files[0].sequence = seq;
    must(m.index_update(&as_conn(&conn1), index_update(&files)));

    let comp = m.test_completion(*DEVICE2, &fcfg.id);
    assert_eq!(
        comp.need_items, 1,
        "Expected one needed item for device2, got {}",
        comp.need_items
    );

    // Pretend we had an index reset on device 1
    must(m.index(&as_conn(&conn1), index(&files)));
    let comp = m.test_completion(*DEVICE2, &fcfg.id);
    assert_eq!(
        comp.need_items, 1,
        "Expected one needed item for device2, got {}",
        comp.need_items
    );
}

#[test]
fn test_cc_check_encryption() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, w);
    if let Some(cancel) = m.cancel.lock().clone() {
        cancel.cancel();
    }
    go::defer!(cleanup_model(&m));

    let set_token = |token: &[u8]| {
        m.mut_
            .write()
            .folder_encryption_password_tokens
            .insert(fcfg.id.clone(), token.to_vec());
    };

    let pw = "foo";
    let token = protocol::password_token(&m.key_gen, &fcfg.id, pw);
    set_token(&token);

    struct TestCase {
        token_remote: Vec<u8>,
        token_local: Vec<u8>,
        is_encrypted_remote: bool,
        is_encrypted_local: bool,
        expected_err: Option<Error>,
    }
    let tc = |token_remote: &[u8],
              token_local: &[u8],
              is_encrypted_remote: bool,
              is_encrypted_local: bool,
              expected_err: Option<&std::sync::LazyLock<Error>>| TestCase {
        token_remote: token_remote.to_vec(),
        token_local: token_local.to_vec(),
        is_encrypted_remote,
        is_encrypted_local,
        expected_err: expected_err.map(|e| (**e).clone()),
    };
    let test_cases = vec![
        tc(
            &token,
            &token,
            false,
            false,
            Some(&crate::ERR_ENCRYPTION_INV_CONFIG_REMOTE),
        ),
        tc(
            &[],
            &[],
            true,
            true,
            Some(&crate::ERR_ENCRYPTION_INV_CONFIG_LOCAL),
        ),
        tc(
            &token,
            &[],
            false,
            false,
            Some(&crate::ERR_ENCRYPTION_NOT_ENCRYPTED_LOCAL),
        ),
        tc(&token, &[], true, false, None),
        tc(&token, &[], false, true, None),
        tc(&[], &token, true, false, None),
        tc(&[], &token, false, true, None),
        tc(
            &[],
            &token,
            false,
            false,
            Some(&crate::ERR_ENCRYPTION_NOT_ENCRYPTED_LOCAL),
        ),
        tc(
            &[],
            &[],
            true,
            false,
            Some(&crate::ERR_ENCRYPTION_PLAIN_FOR_REMOTE_ENCRYPTED),
        ),
        tc(
            &[],
            &[],
            false,
            true,
            Some(&crate::ERR_ENCRYPTION_PLAIN_FOR_RECEIVE_ENCRYPTED),
        ),
        tc(&[], &[], false, false, None),
    ];

    for (i, tc) in test_cases.iter().enumerate() {
        let mut tfcfg = fcfg.copy();
        if tc.is_encrypted_local {
            tfcfg.r#type = config::FOLDER_TYPE_RECEIVE_ENCRYPTED;
            set_token(&token);
        }
        let mut dcfg = fdev(*DEVICE1);
        if tc.is_encrypted_remote {
            dcfg.encryption_password = pw.to_string();
        }

        let device_infos = crate::ClusterConfigDeviceInfo {
            remote: protocol::Device {
                id: *DEVICE1,
                encryption_password_token: tc.token_remote.clone(),
                ..Default::default()
            },
            local: protocol::Device {
                id: *MY_ID,
                encryption_password_token: tc.token_local.clone(),
                ..Default::default()
            },
        };
        let err = m
            .cc_check_encryption(&tfcfg, &dcfg, &device_infos, false)
            .err();
        assert_eq!(
            err, tc.expected_err,
            "Testcase {i}: Expected error {:?}, got {:?}",
            tc.expected_err, err
        );

        if tc.expected_err.is_none() {
            let err = m
                .cc_check_encryption(&tfcfg, &dcfg, &device_infos, true)
                .err();
            if tc.is_encrypted_remote || tc.is_encrypted_local {
                assert!(
                    err.is_none(),
                    "Testcase {i}: Expected no error, got {err:?}"
                );
            } else {
                assert!(
                    err.as_ref() == Some(&*crate::ERR_ENCRYPTION_NOT_ENCRYPTED_UNTRUSTED),
                    "Testcase {i}: Expected error {}, got {err:?}",
                    *crate::ERR_ENCRYPTION_NOT_ENCRYPTED_UNTRUSTED
                );
            }
        }

        if err.is_some() || (!tc.is_encrypted_remote && !tc.is_encrypted_local) {
            continue;
        }

        if tc.is_encrypted_local {
            set_token(b"notAMatch");
        } else {
            dcfg.encryption_password = "notAMatch".to_string();
        }
        let err = m
            .cc_check_encryption(&tfcfg, &dcfg, &device_infos, false)
            .err();
        assert!(
            err.as_ref() == Some(&*crate::ERR_ENCRYPTION_PASSWORD),
            "Testcase {i}: Expected error {}, got {err:?}",
            *crate::ERR_ENCRYPTION_PASSWORD
        );
    }
}

#[test]
fn test_cc_folder_not_running() {
    let t = T::new();
    // Create the folder, but don't start it.
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let tfs = fcfg.filesystem(&[]);
    let m = new_test_model(&t, w, *MY_ID, Vec::new());
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    // A connection can happen before all the folders are started.
    let (cc, _) = m.generate_cluster_config(*DEVICE1);
    assert_eq!(
        cc.folders.len(),
        1,
        "Expected 1 folder in CC, got {}",
        cc.folders.len()
    );
    let folder = &cc.folders[0];
    assert_eq!(
        folder.id, fcfg.id,
        "Expected folder {}, got {}",
        fcfg.id, folder.id
    );
    assert_eq!(
        folder.devices.len(),
        2,
        "Expected 2 devices in CC, got {}",
        folder.devices.len()
    );
    let mut local = &folder.devices[1];
    if local.id != *MY_ID {
        local = &folder.devices[0];
    }
    assert!(
        !(folder.stop_reason != protocol::FOLDER_STOP_REASON_PAUSED
            && local.index_id == protocol::IndexID(0)),
        "Folder isn't paused, but index-id is zero"
    );
}

#[test]
fn test_pending_folder() {
    let t = T::new();
    let (w, _) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, w.clone());
    go::defer!(cleanup_model(&m));

    crate::testutils_test::set_device(&*w, dev(*DEVICE2));
    let pfolder = "default";
    let of = db::ObservedFolder {
        time: go::time::now().truncate(Duration::from_secs(1)),
        label: pfolder.to_string(),
        ..Default::default()
    };
    must(
        m.observed
            .add_or_update_pending_folder(pfolder, &of, *DEVICE2),
    );
    let device_folders = must_v(m.pending_folders(protocol::EMPTY_DEVICE_ID));
    let pf = device_folders
        .get(pfolder)
        .unwrap_or_else(|| panic!("folder {pfolder} not pending"));
    assert!(
        pf.offered_by.contains_key(&*DEVICE2),
        "folder {pfolder} not pending for device {}",
        *DEVICE2
    );
    assert!(
        pf.offered_by.len() <= 1,
        "folder {pfolder} pending for too many devices {:?}",
        pf.offered_by
    );

    let device3 = must_v(protocol::device_id_from_string(
        "AIBAEAQ-CAIBAEC-AQCAIBA-EAQCAIA-BAEAQCA-IBAEAQC-CAIBAEA-QCAIBA7",
    ));
    crate::testutils_test::set_device(&*w, dev(device3));
    must(
        m.observed
            .add_or_update_pending_folder(pfolder, &of, device3),
    );
    let device_folders = must_v(m.pending_folders(*DEVICE2));
    let pf = device_folders
        .get(pfolder)
        .unwrap_or_else(|| panic!("folder {pfolder} not pending when filtered"));
    assert!(
        pf.offered_by.contains_key(&*DEVICE2),
        "folder {pfolder} not pending for device {} when filtered",
        *DEVICE2
    );
    assert!(
        !pf.offered_by.contains_key(&device3),
        "folder {pfolder} pending for device {device3}, but not filtered out"
    );

    let waiter = must_v(w.remove_device(device3));
    waiter.wait();
    let device_folders = must_v(m.pending_folders(protocol::EMPTY_DEVICE_ID));
    let pf = device_folders
        .get(pfolder)
        .unwrap_or_else(|| panic!("folder {pfolder} not pending"));
    assert!(
        !pf.offered_by.contains_key(&device3),
        "folder {pfolder} pending for removed device {device3}"
    );

    let waiter = must_v(w.remove_folder(pfolder));
    waiter.wait();
    let device_folders = must_v(m.pending_folders(protocol::EMPTY_DEVICE_ID));
    assert!(
        !device_folders.contains_key(pfolder),
        "folder {pfolder} still pending after local removal"
    );
}

#[test]
fn test_deleted_not_locally_changed_receive_only() {
    deleted_not_locally_changed(config::FOLDER_TYPE_RECEIVE_ONLY);
}

#[test]
fn test_deleted_not_locally_changed_receive_encrypted() {
    deleted_not_locally_changed(config::FOLDER_TYPE_RECEIVE_ENCRYPTED);
}

fn deleted_not_locally_changed(ft: config::FolderType) {
    let t = T::new();
    let (w, mut fcfg) = new_default_cfg_wrapper(&t);
    let tfs = fcfg.filesystem(&[]);
    fcfg.r#type = ft;
    crate::testutils_test::set_folder(&*w, fcfg.clone());
    let m = setup_model(&t, w);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let name = "foo";
    write_file(&tfs, name, &[]);
    must(m.scan_folder(&fcfg.id));

    let fi = must_v(m.current_folder_file(&fcfg.id, name)).expect("File hasn't been added");
    assert!(
        fi.is_receive_only_changed(),
        "File isn't receive-only-changed"
    );

    must(tfs.remove(name));
    must(m.scan_folder(&fcfg.id));

    let fi = must_v(m.current_folder_file(&fcfg.id, name));
    assert!(fi.is_none(), "Expected file to be removed from db");
}

fn equal_strings_in_any_order(a: &[String], b: &[&str]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut a = a.to_vec();
    let mut b = b.to_vec();
    a.sort();
    b.sort();
    a.iter().zip(b).all(|(a, b)| a == b)
}

/// modtimeTruncatingFS is a FileSystem that returns modification times only
/// to the closest two "trunc" interval. Go embeds fs.Filesystem; here every
/// method but lstat, stat and walk delegates to the filesystem field.
struct ModtimeTruncatingFS {
    trunc: Duration,
    filesystem: Arc<dyn fs::Filesystem>,
}

impl fs::Filesystem for ModtimeTruncatingFS {
    fn chmod(&self, name: &str, mode: fs::FileMode) -> Result<(), Error> {
        self.filesystem.chmod(name, mode)
    }
    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        self.filesystem.lchown(name, uid, gid)
    }
    fn chtimes(
        &self,
        name: &str,
        atime: go::time::Time,
        mtime: go::time::Time,
    ) -> Result<(), Error> {
        self.filesystem.chtimes(name, atime, mtime)
    }
    fn create(&self, name: &str) -> Result<Arc<dyn fs::File>, Error> {
        self.filesystem.create(name)
    }
    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        self.filesystem.create_symlink(target, name)
    }
    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        self.filesystem.dir_names(name)
    }
    fn lstat(&self, name: &str) -> Result<Arc<dyn fs::FileInfo>, Error> {
        println!("lstat {name}");
        let info = self.filesystem.lstat(name)?;
        Ok(Arc::new(ModtimeTruncatingFileInfo {
            trunc: self.trunc,
            file_info: info,
        }))
    }
    fn mkdir(&self, name: &str, perm: fs::FileMode) -> Result<(), Error> {
        self.filesystem.mkdir(name, perm)
    }
    fn mkdir_all(&self, name: &str, perm: fs::FileMode) -> Result<(), Error> {
        self.filesystem.mkdir_all(name, perm)
    }
    fn open(&self, name: &str) -> Result<Arc<dyn fs::File>, Error> {
        self.filesystem.open(name)
    }
    fn open_file(
        &self,
        name: &str,
        flags: i64,
        mode: fs::FileMode,
    ) -> Result<Arc<dyn fs::File>, Error> {
        self.filesystem.open_file(name, flags, mode)
    }
    fn read_symlink(&self, name: &str) -> Result<String, Error> {
        self.filesystem.read_symlink(name)
    }
    fn remove(&self, name: &str) -> Result<(), Error> {
        self.filesystem.remove(name)
    }
    fn remove_all(&self, name: &str) -> Result<(), Error> {
        self.filesystem.remove_all(name)
    }
    fn rename(&self, oldname: &str, newname: &str) -> Result<(), Error> {
        self.filesystem.rename(oldname, newname)
    }
    fn stat(&self, name: &str) -> Result<Arc<dyn fs::FileInfo>, Error> {
        println!("stat {name}");
        let info = self.filesystem.stat(name)?;
        Ok(Arc::new(ModtimeTruncatingFileInfo {
            trunc: self.trunc,
            file_info: info,
        }))
    }
    fn walk(&self, root: &str, walk_fn: &mut fs::WalkFunc<'_>) -> Result<(), Error> {
        let trunc = self.trunc;
        self.filesystem.walk(root, &mut |path, info, err| {
            if let Some(err) = err {
                return walk_fn(path, None, Some(err));
            }
            let info = info.map(|info| -> Arc<dyn fs::FileInfo> {
                println!("walk {}", info.name());
                Arc::new(ModtimeTruncatingFileInfo {
                    trunc,
                    file_info: info,
                })
            });
            walk_fn(path, info, None)
        })
    }
    fn watch(
        &self,
        path: &str,
        ignore: Arc<dyn fs::Matcher>,
        ctx: &go::context::Context,
        ignore_perms: bool,
    ) -> Result<(go::chan::Receiver<fs::Event>, go::chan::Receiver<Error>), Error> {
        self.filesystem.watch(path, ignore, ctx, ignore_perms)
    }
    fn hide(&self, name: &str) -> Result<(), Error> {
        self.filesystem.hide(name)
    }
    fn unhide(&self, name: &str) -> Result<(), Error> {
        self.filesystem.unhide(name)
    }
    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
        self.filesystem.glob(pattern)
    }
    fn roots(&self) -> Result<Vec<String>, Error> {
        self.filesystem.roots()
    }
    fn usage(&self, name: &str) -> Result<fs::Usage, Error> {
        self.filesystem.usage(name)
    }
    fn type_(&self) -> fs::FilesystemType {
        self.filesystem.type_()
    }
    fn uri(&self) -> String {
        self.filesystem.uri()
    }
    fn options(&self) -> Vec<Arc<dyn fs::Option>> {
        self.filesystem.options()
    }
    fn same_file(&self, fi1: &dyn fs::FileInfo, fi2: &dyn fs::FileInfo) -> bool {
        self.filesystem.same_file(fi1, fi2)
    }
    fn platform_data(
        &self,
        name: &str,
        with_ownership: bool,
        with_xattrs: bool,
        xattr_filter: &dyn fs::XattrFilter,
    ) -> Result<protocol::PlatformData, Error> {
        self.filesystem
            .platform_data(name, with_ownership, with_xattrs, xattr_filter)
    }
    fn get_xattr(
        &self,
        name: &str,
        xattr_filter: &dyn fs::XattrFilter,
    ) -> Result<Vec<protocol::Xattr>, Error> {
        self.filesystem.get_xattr(name, xattr_filter)
    }
    fn set_xattr(
        &self,
        path: &str,
        xattrs: &[protocol::Xattr],
        xattr_filter: &dyn fs::XattrFilter,
    ) -> Result<(), Error> {
        self.filesystem.set_xattr(path, xattrs, xattr_filter)
    }
    fn underlying(&self) -> Option<Arc<dyn fs::Filesystem>> {
        Some(self.filesystem.clone())
    }
}

/// Go's modtimeTruncatingFileInfo: embeds fs.FileInfo and overrides ModTime.
#[derive(Debug)]
struct ModtimeTruncatingFileInfo {
    trunc: Duration,
    file_info: Arc<dyn fs::FileInfo>,
}

impl fs::FileInfo for ModtimeTruncatingFileInfo {
    fn name(&self) -> &str {
        self.file_info.name()
    }
    fn mode(&self) -> fs::FileMode {
        self.file_info.mode()
    }
    fn size(&self) -> i64 {
        self.file_info.size()
    }
    fn mod_time(&self) -> go::time::Time {
        self.file_info.mod_time().truncate(self.trunc)
    }
    fn is_dir(&self) -> bool {
        self.file_info.is_dir()
    }
    fn sys(&self) -> Option<&dyn std::any::Any> {
        self.file_info.sys()
    }
    fn is_regular(&self) -> bool {
        self.file_info.is_regular()
    }
    fn is_symlink(&self) -> bool {
        self.file_info.is_symlink()
    }
    fn owner(&self) -> i64 {
        self.file_info.owner()
    }
    fn group(&self) -> i64 {
        self.file_info.group()
    }
}

/// Go's countIterator: counts what the iterator yields and fails the test
/// on its error.
#[track_caller]
fn count_iterator<T>((it, err_fn): (go::iter::Seq<'_, T>, db::ErrFn<'_>)) -> usize {
    let mut count = 0;
    it(&mut |_| {
        count += 1;
        true
    });
    must(err_fn());
    count
}

/// An Index for a folder the receiver does not share with the sender, or has
/// paused, is dropped: the receiver's next ClusterConfig tells the sender. An
/// Index for a folder that is configured and running but has no index handler
/// means the handshake went wrong, and ends the connection.
#[test]
fn test_index_for_a_folder_without_an_index_handler() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let mut paused = fcfg.copy();
    paused.id = "paused".to_string();
    paused.paused = true;
    crate::testutils_test::set_folder(&*w, paused);
    let mut unshared = fcfg.copy();
    unshared.id = "unshared".to_string();
    unshared.devices = vec![fdev(*MY_ID)];
    crate::testutils_test::set_folder(&*w, unshared);
    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));

    let conn = as_conn(&new_fake_connection(*DEVICE1, as_model(&m)));
    m.add_connection(conn.clone(), Hello::default());
    must(m.cluster_config(&conn, ClusterConfig::default()));

    for folder in ["unknown", "unshared", "paused"] {
        let res = m.index(
            &conn,
            Index {
                folder: folder.to_string(),
                ..Default::default()
            },
        );
        assert!(
            res.is_ok(),
            "Index for {folder} folder: {res:?}, want dropped"
        );
        let res = m.index_update(
            &conn,
            protocol::IndexUpdate {
                folder: folder.to_string(),
                ..Default::default()
            },
        );
        assert!(
            res.is_ok(),
            "IndexUpdate for {folder} folder: {res:?}, want dropped"
        );
    }
    let res = m.index(
        &conn,
        Index {
            folder: fcfg.id.clone(),
            ..Default::default()
        },
    );
    assert!(
        matches!(&res, Err(err) if go::errors::is(err, &crate::ERR_FOLDER_MISSING)),
        "Index for a running folder without an index handler: {res:?}, want {}",
        *crate::ERR_FOLDER_MISSING
    );
}

/// The peer keeps announcing a folder we stopped sharing with it, and does not
/// send a new ClusterConfig when we share it again. Its index must still find a
/// handler once we do.
#[test]
fn test_index_after_the_folder_is_shared_again() {
    type Stop = fn(&mut config::Configuration, &str);
    let stops: [(&str, Stop); 2] = [
        ("removed", |cfg, folder| {
            cfg.folders.retain(|f| f.id != folder);
        }),
        ("unshared", |cfg, folder| {
            let (_, i) = cfg.folder(folder).expect("folder exists");
            cfg.folders[i].devices.retain(|d| d.device_id != *DEVICE1);
        }),
    ];
    for (name, stop) in stops {
        let t = T::new();
        let (w, fcfg) = new_default_cfg_wrapper(&t);
        let m = setup_model(&t, w.clone());
        go::defer!(cleanup_model(&m));
        let conn = add_fake_conn(&m, *DEVICE1, &fcfg.id);
        let shared = w.raw_copy();

        let mut stopped = shared.copy();
        stop(&mut stopped, &fcfg.id);
        replace(&*w, stopped);
        let index = || Index {
            folder: fcfg.id.clone(),
            ..Default::default()
        };
        if let Err(err) = m.index(&as_conn(&conn), index()) {
            panic!("{name}: Index while not shared: {err}, want dropped");
        }

        replace(&*w, shared);
        if let Err(err) = m.index(&as_conn(&conn), index()) {
            panic!("{name}: Index once shared again: {err}");
        }
    }
}
