use std::sync::{Arc, LazyLock};

use regex::Regex;

use crate::bep_fileinfo::{BlockInfo, FileInfo};
use crate::encryption::{
    BASE32_HEX, ENCRYPTED_DIR_EXTENSION, KeyGenerator, MAX_PATH_COMPONENT, decrypt_bytes,
    decrypt_file_info, decrypt_name, encrypt_bytes, encrypt_deterministic, encrypt_file_info,
    encrypt_name, is_encrypted_parent, new_key_generator,
};
use crate::protocol::{MIN_BLOCK_SIZE, check_file_info_consistency};

pub(crate) static TEST_KEY_GEN: LazyLock<Arc<KeyGenerator>> = LazyLock::new(new_key_generator);

// Go skips some of these tests when Go 1.20's race detector breaks its
// crypto (https://github.com/syncthing/syncthing/issues/8799); that does
// not apply here.

#[test]
fn test_en_decrypt_name() {
    let pattern = Regex::new(&format!(
        "^[0-9A-V]{}/[0-9A-V]{{2}}/([0-9A-V]{{{}}}/)*[0-9A-V]{{1,{}}}$",
        regex::escape(ENCRYPTED_DIR_EXTENSION),
        MAX_PATH_COMPONENT,
        MAX_PATH_COMPONENT - 1
    ))
    .unwrap();

    let make_name =
        |n: usize| -> String { (0..n).map(|i| (b'a' + (i % 26) as u8) as char).collect() };

    let key = [0u8; 32];
    let cases = [
        String::new(),
        "foo".to_string(),
        "a longer name/with/slashes and spaces".to_string(),
        make_name(MAX_PATH_COMPONENT),
        make_name(1 + MAX_PATH_COMPONENT),
        make_name(2 * MAX_PATH_COMPONENT),
        make_name(1 + 2 * MAX_PATH_COMPONENT),
    ];
    for tc in &cases {
        let mut prev = String::new();
        for _ in 0..5 {
            let enc = encrypt_name(tc, &key);
            assert!(
                prev.is_empty() || prev == enc,
                "name should always encrypt the same"
            );
            prev = enc.clone();
            assert!(
                tc.is_empty() || !enc.contains(tc.as_str()),
                "shouldn't contain plaintext"
            );
            assert!(
                pattern.is_match(&enc),
                "encrypted name {enc} doesn't match {pattern}"
            );

            let dec = decrypt_name(&enc, &key).unwrap();
            assert_eq!(&dec, tc, "mismatch after decryption");
            println!("{tc:?} encrypts as {enc:?}");
        }
    }
}

#[test]
fn test_key_derivation() {
    let folder_key = TEST_KEY_GEN.key_from_password("my folder", "my password");
    let encrypted_name = encrypt_deterministic(b"filename.txt", &folder_key, None);
    assert_eq!(
        BASE32_HEX.encode(&encrypted_name),
        "3T5957I4IOA20VEIEER6JSQG0PEPIRV862II3K7LOF75Q",
        "encrypted name mismatch"
    );

    let file_key = TEST_KEY_GEN.file_key("filename.txt", &folder_key);
    // fmt.Println(base32Hex.EncodeToString(encryptBytes([]byte("hello world"), fileKey))) => A1IPD...
    const ENCRYPTED: &str =
        "A1IPD28ISL7VNPRSSSQM2L31L3IJPC08283RO89J5UG0TI9P38DO9RFGK12DK0KD7PKQP6U51UL2B6H96O";
    let bs = BASE32_HEX.decode(ENCRYPTED.as_bytes()).unwrap();
    let dec = decrypt_bytes(&bs, &file_key).unwrap();
    assert_eq!(dec, b"hello world", "decryption mismatch");
}

#[test]
fn test_decrypt_name_invalid() {
    let key = [0u8; 32];
    for c in [
        "T.syncthing-enc/OD",
        "T.syncthing-enc/OD/",
        "T.wrong-extension/OD/PHVDD67S7FI2K5QQMPSOFSK",
        "OD/PHVDD67S7FI2K5QQMPSOFSK",
    ] {
        assert!(decrypt_name(c, &key).is_err(), "no error for {c:?}");
    }
}

#[test]
fn test_en_decrypt_bytes() {
    let key = [0u8; 32];
    let cases: [&[u8]; 2] = [&[], &[1, 2, 3, 4, 5]];
    for tc in cases {
        let mut prev: Vec<u8> = Vec::new();
        for _ in 0..5 {
            let enc = encrypt_bytes(tc, &key);
            assert_ne!(enc, prev, "encryption should not repeat");
            prev = enc.clone();
            if !tc.is_empty() {
                assert!(
                    !enc.windows(tc.len()).any(|w| w == tc),
                    "shouldn't contain plaintext"
                );
            }
            let dec = decrypt_bytes(&enc, &key).unwrap();
            assert_eq!(dec, tc, "mismatch after decryption");
        }
    }
}

fn enc_file_info() -> FileInfo {
    FileInfo {
        name: "hello".into(),
        size: 45,
        permissions: 0o755,
        modified_s: 8080,
        sequence: 1000,
        blocks: vec![
            BlockInfo {
                offset: 0,
                size: 45,
                hash: vec![1, 2, 3],
            },
            BlockInfo {
                offset: 45,
                size: 45,
                hash: vec![1, 2, 3],
            },
        ],
        ..Default::default()
    }
}

#[test]
fn test_en_decrypt_file_info() {
    let key = [0u8; 32];
    let fi = enc_file_info();

    let mut enc = encrypt_file_info(&TEST_KEY_GEN, &fi, &key);
    assert_ne!(
        enc.blocks[0].hash, enc.blocks[1].hash,
        "block hashes should not repeat when on different offsets"
    );
    assert!(
        enc.raw_block_size as i64 >= MIN_BLOCK_SIZE,
        "Too small raw block size: {}",
        enc.raw_block_size
    );
    assert_eq!(
        enc.sequence, fi.sequence,
        "encrypted fileinfo didn't maintain sequence number"
    );
    let again = encrypt_file_info(&TEST_KEY_GEN, &fi, &key);
    assert_eq!(
        enc.blocks[0].hash, again.blocks[0].hash,
        "block hashes should remain stable (0)"
    );
    assert_eq!(
        enc.blocks[1].hash, again.blocks[1].hash,
        "block hashes should remain stable (1)"
    );

    // Simulate the remote setting the sequence number when writing to db
    enc.sequence = 10;

    let mut dec = decrypt_file_info(&TEST_KEY_GEN, &enc, &key).unwrap();
    assert_eq!(
        dec.sequence, enc.sequence,
        "decrypted fileinfo didn't maintain sequence number"
    );
    dec.sequence = fi.sequence;
    assert_eq!(fi, dec, "mismatch after decryption");
}

#[test]
fn test_encrypted_file_info_consistency() {
    let key = [0u8; 32];
    let mut files = [enc_file_info(), enc_file_info()];
    files[1].set_ignored();
    for (i, f) in files.iter().enumerate() {
        let enc = encrypt_file_info(&TEST_KEY_GEN, f, &key);
        if let Err(err) = check_file_info_consistency(&enc) {
            panic!("{i}: {err}");
        }
    }
}

#[test]
fn test_is_encrypted_parent() {
    let comp = rand::string(MAX_PATH_COMPONENT);
    let ext = ENCRYPTED_DIR_EXTENSION;
    let cases: Vec<(String, bool)> = vec![
        ("".into(), false),
        (".".into(), false),
        ("/".into(), false),
        (format!("12{ext}"), false),
        (format!("1{ext}"), true),
        (format!("1{ext}/b"), false),
        (format!("1{ext}/bc"), true),
        (format!("1{ext}/bcd"), false),
        (format!("1{ext}/bc/foo"), false),
        ("1.12/22".into(), false),
        (format!("1{ext}/bc/{comp}"), true),
        (format!("1{ext}/bc/{comp}/{comp}"), true),
        (format!("1{ext}/bc/{comp}a"), false),
        (format!("1{ext}/bc/{comp}/a/{comp}"), false),
    ];
    for (path, is) in cases {
        let comps: Vec<&str> = path.split('/').collect();
        let res = is_encrypted_parent(&comps);
        assert_eq!(res, is, "{path}: got {res}, expected {is}");
    }
}
