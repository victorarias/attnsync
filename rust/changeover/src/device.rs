use sha2::{Digest, Sha256};

const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

/// What the Go engine called the device that was made from `seed` (`NewDeviceID` in
/// `lib/protocol/deviceid.go`), as its index has it.
pub fn go_device_id(seed: &[u8]) -> String {
    let hash = Sha256::digest(seed);
    // 256 bits are 51 digits of 5 and one bit more.
    let digit = |at: usize| {
        let bit = |n: usize| hash.get(n / 8).map_or(0, |byte| byte >> (7 - n % 8) & 1);
        (at * 5..at * 5 + 5).fold(0, |digit, n| digit << 1 | bit(n))
    };
    let digits: Vec<u8> = (0..52).map(digit).collect();
    let checked = digits.chunks(13).flat_map(|part| {
        let checks = check(part);
        part.iter().copied().chain([checks])
    });
    let letters: Vec<char> = checked
        .map(|digit| char::from(ALPHABET[usize::from(digit)]))
        .collect();
    let groups: Vec<String> = letters.chunks(7).map(|g| g.iter().collect()).collect();
    groups.join("-")
}

/// `luhn32` in `lib/protocol/luhn.go`, which is not quite Luhn's.
fn check(digits: &[u8]) -> u8 {
    let weighed = digits.iter().zip([1, 2].into_iter().cycle());
    let sum: u8 = weighed.fold(0, |sum, (digit, factor)| {
        let of = digit * factor;
        (sum + of / 32 + of % 32) % 32
    });
    (32 - sum) % 32
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The ids are what `NewDeviceID` answered.
    #[test]
    fn a_device_is_called_what_the_go_engine_called_it() {
        for (daemon, id) in [
            (
                "d-one",
                "XIK66UA-AH5XVSV-AQYYF2A-RT2H2RE-NEBSG4O-YX3ROLB-2RRNKJR-XP4JNAR",
            ),
            (
                "2f0c6a52-6f1e-4b43-9a53-0d7a6f7f1c11",
                "3UVQ2XW-YHX662L-2BOIRVX-XVW6EB3-J4GGWJA-SOAF2OJ-WFNMDS3-R2HMLAL",
            ),
        ] {
            assert_eq!(go_device_id(format!("attn-daemon:{daemon}").as_bytes()), id);
        }
    }
}
