// Conversion of lib/config/ldaptransport.go.

use std::fmt;

use go::errors::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct LDAPTransport(pub i32);

pub const LDAP_TRANSPORT_PLAIN: LDAPTransport = LDAPTransport(0);
pub const LDAP_TRANSPORT_TLS: LDAPTransport = LDAPTransport(2);
pub const LDAP_TRANSPORT_START_TLS: LDAPTransport = LDAPTransport(3);

impl fmt::Display for LDAPTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            LDAP_TRANSPORT_PLAIN => "plain",
            LDAP_TRANSPORT_TLS => "tls",
            LDAP_TRANSPORT_START_TLS => "starttls",
            _ => "unknown",
        })
    }
}

impl LDAPTransport {
    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = match bs {
            b"plain" => LDAP_TRANSPORT_PLAIN,
            b"tls" => LDAP_TRANSPORT_TLS,
            b"starttls" => LDAP_TRANSPORT_START_TLS,
            _ => LDAP_TRANSPORT_PLAIN,
        };
        Ok(())
    }
}

crate::encoding::text_marshaler!(LDAPTransport, LDAP_TRANSPORT_PLAIN);
