// Conversion of lib/config/authmode.go.

use std::fmt;

use go::errors::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct AuthMode(pub i32);

pub const AUTH_MODE_STATIC: AuthMode = AuthMode(0);
pub const AUTH_MODE_LDAP: AuthMode = AuthMode(1);

impl fmt::Display for AuthMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            AUTH_MODE_STATIC => "static",
            AUTH_MODE_LDAP => "ldap",
            _ => "unknown",
        })
    }
}

impl AuthMode {
    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = match bs {
            b"ldap" => AUTH_MODE_LDAP,
            b"static" => AUTH_MODE_STATIC,
            _ => AUTH_MODE_STATIC,
        };
        Ok(())
    }
}

crate::encoding::text_marshaler!(AuthMode, AUTH_MODE_STATIC);
