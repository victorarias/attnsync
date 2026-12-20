// Conversion of lib/config/versioningconfiguration.go.

use std::collections::BTreeMap;

use go::errors::Error;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::FilesystemType;
use crate::encoding::{Element, Encoder, XmlStruct};

/// VersioningConfiguration is used in the code and for JSON serialization
///
/// Go's `map[string]string` of params is a [BTreeMap], so it serializes in
/// key order as Go's encoders do.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct VersioningConfiguration {
    #[serde(rename = "type")]
    pub r#type: String,
    #[serde(rename = "params")]
    pub params: BTreeMap<String, String>,
    #[serde(rename = "cleanupIntervalS")]
    pub cleanup_interval_s: i64,
    #[serde(rename = "fsPath")]
    pub fs_path: String,
    #[serde(rename = "fsType")]
    pub fs_type: FilesystemType,
}

structutil::structutil!(VersioningConfiguration {
    defaults { cleanup_interval_s = "3600", fs_type = "basic" }
});

impl VersioningConfiguration {
    pub fn reset(&mut self) {
        *self = VersioningConfiguration::default();
    }
}

/// internalVersioningConfiguration is used in XML serialization
#[derive(Clone, Debug, Default, PartialEq)]
struct InternalVersioningConfiguration {
    r#type: String,
    params: Vec<InternalParam>,
    cleanup_interval_s: i64,
    fs_path: String,
    fs_type: FilesystemType,
}

structutil::structutil!(InternalVersioningConfiguration {
    defaults { cleanup_interval_s = "3600", fs_type = "basic" }
});

crate::encoding::xml_struct!(InternalVersioningConfiguration {
    r#type: "type,attr,omitempty",
    params: "param",
    cleanup_interval_s: "cleanupIntervalS",
    fs_path: "fsPath",
    fs_type: "fsType",
});

#[derive(Clone, Debug, Default, PartialEq)]
struct InternalParam {
    key: String,
    val: String,
}

crate::encoding::xml_struct!(InternalParam {
    key: "key,attr",
    val: "val,attr",
});

impl VersioningConfiguration {
    pub fn copy(&self) -> VersioningConfiguration {
        self.clone()
    }

    pub fn unmarshal_json(&mut self, data: &[u8]) -> Result<(), Error> {
        structutil::set_defaults(self);
        crate::encoding::json_unmarshal_into(self, data)
    }
}

/// What [VersioningConfiguration::unmarshal_json] does before decoding, for
/// a versioning configuration met while decoding an enclosing value: Go's
/// decoder calls `UnmarshalJSON` on it, which sets the defaults first.
pub(crate) fn set_defaults_json(v: &mut Value) -> Result<(), Error> {
    let mut c: VersioningConfiguration =
        serde_json::from_value(v.clone()).map_err(crate::encoding::json_error)?;
    structutil::set_defaults(&mut c);
    *v = serde_json::to_value(c).map_err(crate::encoding::json_error)?;
    Ok(())
}

impl XmlStruct for VersioningConfiguration {
    fn unmarshal_xml(&mut self, el: &Element) -> Result<(), Error> {
        let mut int_cfg = InternalVersioningConfiguration::default();
        structutil::set_defaults(&mut int_cfg);
        int_cfg.unmarshal_xml(el)?;
        self.set_from_internal(int_cfg);
        Ok(())
    }

    fn marshal_xml(&self, e: &mut Encoder, name: &str) {
        // Using EncodeElement instead of plain Encode ensures that we use the
        // outer tag name from the VersioningConfiguration (i.e.,
        // `<versioning>`) rather than whatever the internal representation
        // would otherwise be.
        self.to_internal().marshal_xml(e, name);
    }
}

crate::encoding::xml_struct_field!(VersioningConfiguration);

impl VersioningConfiguration {
    fn to_internal(&self) -> InternalVersioningConfiguration {
        let mut tmp = InternalVersioningConfiguration {
            r#type: self.r#type.clone(),
            cleanup_interval_s: self.cleanup_interval_s,
            fs_path: self.fs_path.clone(),
            fs_type: self.fs_type.clone(),
            ..Default::default()
        };
        for (k, v) in &self.params {
            tmp.params.push(InternalParam {
                key: k.clone(),
                val: v.clone(),
            });
        }
        tmp.params.sort_by(|a, b| a.key.cmp(&b.key));
        tmp
    }

    fn set_from_internal(&mut self, int_cfg: InternalVersioningConfiguration) {
        self.r#type = int_cfg.r#type;
        self.cleanup_interval_s = int_cfg.cleanup_interval_s;
        self.fs_path = int_cfg.fs_path;
        self.fs_type = int_cfg.fs_type;
        self.params = BTreeMap::new();
        for p in int_cfg.params {
            self.params.insert(p.key, p.val);
        }
    }
}
