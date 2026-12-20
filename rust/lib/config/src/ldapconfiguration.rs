// Conversion of lib/config/ldapconfiguration.go.

use serde::{Deserialize, Serialize};

use crate::LDAPTransport;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LDAPConfiguration {
    #[serde(rename = "address")]
    pub address: String,
    #[serde(rename = "bindDN")]
    pub bind_dn: String,
    #[serde(rename = "transport")]
    pub transport: LDAPTransport,
    #[serde(rename = "insecureSkipVerify")]
    pub insecure_skip_verify: bool,
    #[serde(rename = "searchBaseDN")]
    pub search_base_dn: String,
    #[serde(rename = "searchFilter")]
    pub search_filter: String,
}

structutil::structutil!(LDAPConfiguration {
    defaults { insecure_skip_verify = "false" }
});

crate::encoding::xml_struct!(LDAPConfiguration {
    address: "address,omitempty",
    bind_dn: "bindDN,omitempty",
    transport: "transport,omitempty",
    insecure_skip_verify: "insecureSkipVerify,omitempty",
    search_base_dn: "searchBaseDN,omitempty",
    search_filter: "searchFilter,omitempty",
});

impl LDAPConfiguration {
    pub fn copy(&self) -> LDAPConfiguration {
        self.clone()
    }
}
