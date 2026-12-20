// Conversion of lib/model/clusterconfig_order_test.go.

use protocol::FolderStopReason;

use crate::new_folder_configuration;
use crate::testutils_test::{
    DEFAULTS, DEVICE1, T, cleanup_model, new_default_cfg_wrapper,
    setup_model_with_connection_from_wrapper,
};

/// Go's `(protocol.FolderStopReason, bool)`: `None` when the folder is absent.
fn folder_state_in(cc: &protocol::ClusterConfig, id: &str) -> Option<FolderStopReason> {
    for f in &cc.folders {
        if f.id == id {
            return Some(f.stop_reason);
        }
    }
    None
}

// A ClusterConfig generated after the configuration gains a folder, but
// before the folder's runner starts, must not announce the folder as
// running: the peer would start sending indexes for it to a folder that
// cannot take them yet.
#[test]
fn test_cluster_config_announces_folder_only_once_running() {
    let t = T::new();
    let (w, _) = new_default_cfg_wrapper(&t);
    let (m, fc) = setup_model_with_connection_from_wrapper(&t, w.clone());
    go::defer!(cleanup_model(&m));

    let mut second = new_folder_configuration(
        &*DEFAULTS.default_cfg_wrapper,
        "second",
        "second",
        config::FILESYSTEM_TYPE_FAKE,
        &format!("{}?content=true", rand::string(32)),
    );
    second.devices.push(config::FolderDeviceConfiguration {
        device_id: *DEVICE1,
        ..Default::default()
    });

    // Holding the read lock keeps the model from starting the folder, so
    // the configuration has it while its runner does not exist yet.
    let st = m.mut_.read();
    let waiter = match w.modify(Box::new(move |cfg: &mut config::Configuration| {
        cfg.set_folder(second)
    })) {
        Ok(waiter) => waiter,
        Err(err) => {
            drop(st);
            panic!("{}", err);
        }
    };
    let (early, _) = m.generate_cluster_config_r_locked(&st, *DEVICE1);
    drop(st);
    waiter.wait();

    let state = folder_state_in(&early, "second");
    if state != Some(protocol::FOLDER_STOP_REASON_PAUSED) {
        panic!(
            "ClusterConfig before the runner started lists second as {:?}, want paused",
            state
        );
    }

    let (sent, _) = fc
        .connection
        .cluster_config_args_for_call(fc.connection.cluster_config_call_count() - 1);
    let state = folder_state_in(&sent, "second");
    if state != Some(protocol::FOLDER_STOP_REASON_RUNNING) {
        panic!(
            "ClusterConfig sent after the folder started lists second as {:?}, want running",
            state
        );
    }
}
