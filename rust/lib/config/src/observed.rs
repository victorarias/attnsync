// Conversion of lib/config/observed.go.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservedFolder {
    #[serde(rename = "time")]
    pub time: go::time::Time,
    #[serde(rename = "id")]
    pub id: String,
    #[serde(rename = "label")]
    pub label: String,
}

crate::encoding::xml_struct!(ObservedFolder {
    time: "time,attr",
    id: "id,attr",
    label: "label,attr",
});

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservedDevice {
    #[serde(rename = "time")]
    pub time: go::time::Time,
    #[serde(rename = "deviceID")]
    pub id: protocol::DeviceID,
    #[serde(rename = "name")]
    pub name: String,
    #[serde(rename = "address")]
    pub address: String,
}

crate::encoding::xml_struct!(ObservedDevice {
    time: "time,attr",
    id: "id,attr",
    name: "name,attr",
    address: "address,attr",
});
