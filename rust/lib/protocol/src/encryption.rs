use std::collections::HashMap;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock};

use aes_siv::KeyInit as _;
use aes_siv::siv::Aes128Siv;
use chacha20poly1305::aead::Aead as _;
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use data_encoding::{BASE32HEX_NOPAD, Encoding};
use go::chan::Receiver;
use go::context::Context;
use go::errorf;
use go::errors::{self, Error};
use go::strconv::quote;
use go::time::Time;
use hkdf::Hkdf;
use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use prost::Message as _;
use sha2::Sha256;

use crate::bep_clusterconfig::ClusterConfig;
use crate::bep_download_progress::DownloadProgress;
use crate::bep_fileinfo::{
    BlockInfo, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FLAG_LOCAL_REMOTE_INVALID, FileInfo,
    file_info_from_wire,
};
use crate::bep_hello::proto_error;
use crate::bep_index_updates::{Index, IndexUpdate};
use crate::bep_request_response::Request;
use crate::deviceid::{DeviceID, ShortID, base32_error};
use crate::protocol::{
    Addr, Connection, ConnectionInfo, RawConnection, RawModel, RequestResponse, Statistics,
};
use crate::vector::{Counter, Vector};

const NONCE_SIZE: usize = 24; // chacha20poly1305.NonceSizeX
const TAG_SIZE: usize = 16; // chacha20poly1305.Overhead()
const KEY_SIZE: usize = 32; // fits both chacha20poly1305 and AES-SIV
const MIN_PADDED_SIZE: i64 = 1024; // smallest block we'll allow
const BLOCK_OVERHEAD: i64 = (TAG_SIZE + NONCE_SIZE) as i64;
pub(crate) const MAX_PATH_COMPONENT: usize = 200; // characters
pub(crate) const ENCRYPTED_DIR_EXTENSION: &str = ".syncthing-enc"; // for top level dirs
const FOLDER_KEY_CACHE_ENTRIES: usize = 1000;
const FILE_KEY_CACHE_ENTRIES: usize = 5000;

/// A folder or file key (Go's `*[keySize]byte`).
pub type Key = [u8; KEY_SIZE];

/// The encryptedModel sits between the encrypted device and the model. It
/// receives encrypted metadata and requests from the untrusted device, so it
/// must decrypt those and answer requests by encrypting the data.
pub(crate) struct EncryptedModel {
    model: Arc<dyn RawModel>,
    pub(crate) folder_keys: Arc<FolderKeyRegistry>,
    key_gen: Arc<KeyGenerator>,
}

pub(crate) fn new_encrypted_model(
    model: Arc<dyn RawModel>,
    key_gen: Arc<KeyGenerator>,
) -> EncryptedModel {
    EncryptedModel {
        model,
        folder_keys: Arc::new(new_folder_key_registry()),
        key_gen,
    }
}

impl RawModel for EncryptedModel {
    fn index(&self, mut idx: Index) -> Result<(), Error> {
        if let Some(folder_key) = self.folder_keys.get(&idx.folder) {
            // incoming index data to be decrypted
            decrypt_file_infos(&self.key_gen, &mut idx.files, &folder_key)?;
        }
        self.model.index(idx)
    }

    fn index_update(&self, mut idx_up: IndexUpdate) -> Result<(), Error> {
        if let Some(folder_key) = self.folder_keys.get(&idx_up.folder) {
            // incoming index data to be decrypted
            decrypt_file_infos(&self.key_gen, &mut idx_up.files, &folder_key)?;
        }
        self.model.index_update(idx_up)
    }

    fn request(&self, mut req: Request) -> Result<Arc<dyn RequestResponse>, Error> {
        let Some(folder_key) = self.folder_keys.get(&req.folder) else {
            return self.model.request(req);
        };

        // Figure out the real file name, offset and size from the encrypted /
        // tweaked values.

        let real_name = match decrypt_name(&req.name, &folder_key) {
            Ok(n) => n,
            Err(err) => return Err(errorf!(err; "decrypting name: {}", err)),
        };
        let real_size = req.size - BLOCK_OVERHEAD;
        let real_offset = req.offset - req.block_no * BLOCK_OVERHEAD;
        if real_offset < 0 {
            panic!("bug: realOffset underflow");
        }

        if req.size < MIN_PADDED_SIZE {
            return Err(errors::new("short request"));
        }

        // Decrypt the block hash.
        let file_key = self.key_gen.file_key(&real_name, &folder_key);
        let additional = (real_offset as u64).to_be_bytes();
        let real_hash = match decrypt_deterministic(&req.hash, &file_key, Some(&additional)) {
            Ok(h) => Ok(h),
            // "Legacy", no offset additional data?
            Err(_) => decrypt_deterministic(&req.hash, &file_key, None),
        };
        let real_hash = match real_hash {
            Ok(h) => h,
            Err(err) => return Err(errorf!(err; "decrypting block hash: {}", err)),
        };

        // Perform that request and grab the data.

        req.name = real_name;
        req.size = real_size;
        req.offset = real_offset;
        req.hash = real_hash;
        let resp = self.model.request(req)?;

        // Encrypt the response. Blocks smaller than minPaddedSize are padded
        // with random data.

        let data = resp.data();
        let enc = if (data.len() as i64) < MIN_PADDED_SIZE {
            let mut nd = vec![0u8; MIN_PADDED_SIZE as usize];
            nd[..data.len()].copy_from_slice(data);
            if rand::read(&mut nd[data.len()..]).is_err() {
                panic!("catastrophic randomness failure");
            }
            encrypt_bytes(&nd, &file_key)
        } else {
            encrypt_bytes(data, &file_key)
        };
        resp.close();
        Ok(Arc::new(RawResponse { data: enc }))
    }

    fn download_progress(&self, p: DownloadProgress) -> Result<(), Error> {
        if self.folder_keys.get(&p.folder).is_none() {
            return self.model.download_progress(p);
        }

        // We currently ignore these, though we could in principle translate
        // them and use partially downloaded encrypted files like we do normal
        // files.
        Ok(())
    }

    fn cluster_config(&self, config: ClusterConfig) -> Result<(), Error> {
        self.model.cluster_config(config)
    }

    fn closed(&self, err: Error) {
        self.model.closed(err)
    }
}

/// The encryptedConnection sits between the model and the encrypted device. It
/// encrypts outgoing metadata and decrypts incoming responses.
///
/// Go embeds the raw connection as its ConnectionInfo; the ConnectionInfo
/// methods here pass through to it.
pub(crate) struct EncryptedConnection {
    pub(crate) conn: Arc<RawConnection>,
    folder_keys: Arc<FolderKeyRegistry>,
    key_gen: Arc<KeyGenerator>,
}

pub(crate) fn new_encrypted_connection(
    conn: Arc<RawConnection>,
    folder_keys: Arc<FolderKeyRegistry>,
    key_gen: Arc<KeyGenerator>,
) -> EncryptedConnection {
    EncryptedConnection {
        conn,
        folder_keys,
        key_gen,
    }
}

impl Connection for EncryptedConnection {
    fn start(&self) {
        self.conn.start()
    }

    fn device_id(&self) -> DeviceID {
        self.conn.device_id()
    }

    fn index(&self, ctx: &Context, mut idx: Index) -> Result<(), Error> {
        if let Some(folder_key) = self.folder_keys.get(&idx.folder) {
            encrypt_file_infos(&self.key_gen, &mut idx.files, &folder_key);
        }
        self.conn.index(ctx, idx)
    }

    fn index_update(&self, ctx: &Context, mut idx_up: IndexUpdate) -> Result<(), Error> {
        if let Some(folder_key) = self.folder_keys.get(&idx_up.folder) {
            encrypt_file_infos(&self.key_gen, &mut idx_up.files, &folder_key);
        }
        self.conn.index_update(ctx, idx_up)
    }

    fn request(&self, ctx: &Context, req: Request) -> Result<Vec<u8>, Error> {
        let Some(folder_key) = self.folder_keys.get(&req.folder) else {
            return self.conn.request(ctx, req);
        };
        let file_key = self.key_gen.file_key(&req.name, &folder_key);

        // Encrypt / adjust the request parameters.

        let mut enc_size = req.size.max(
            // Make a request for minPaddedSize data instead of the smaller
            // block. We'll chop of the extra data later.
            MIN_PADDED_SIZE,
        );
        enc_size += BLOCK_OVERHEAD;
        let enc_name = encrypt_name(&req.name, &folder_key);
        let enc_offset = req.offset + req.block_no * BLOCK_OVERHEAD;
        let enc_hash = encrypt_block_hash(&req.hash, req.offset, &file_key);

        // Perform that request, getting back an encrypted block.

        let enc_req = Request {
            id: req.id,
            folder: req.folder.clone(),
            name: enc_name,
            offset: enc_offset,
            size: enc_size,
            hash: enc_hash,
            block_no: req.block_no,
            ..Default::default()
        };
        let bs = self.conn.request(ctx, enc_req)?;

        // Return the decrypted block (or an error if it fails decryption)

        let mut bs = decrypt_bytes(&bs, &file_key)?;
        // Go's bs[:req.Size]: panics when the block is shorter.
        let _ = &bs[..req.size as usize];
        bs.truncate(req.size as usize);
        Ok(bs)
    }

    fn download_progress(&self, ctx: &Context, dp: DownloadProgress) {
        if self.folder_keys.get(&dp.folder).is_none() {
            self.conn.download_progress(ctx, dp);
        }

        // No need to send these
    }

    fn cluster_config(&self, config: ClusterConfig, passwords: &HashMap<String, String>) {
        self.folder_keys.set_passwords(&self.key_gen, passwords);
        self.conn.cluster_config(config, passwords);
    }

    fn close(&self, err: Error) {
        self.conn.close(err)
    }

    fn closed(&self) -> Receiver<Infallible> {
        self.conn.closed()
    }

    fn statistics(&self) -> Statistics {
        self.conn.statistics()
    }
}

impl ConnectionInfo for EncryptedConnection {
    fn r#type(&self) -> String {
        self.conn.r#type()
    }
    fn transport(&self) -> String {
        self.conn.transport()
    }
    fn is_local(&self) -> bool {
        self.conn.is_local()
    }
    fn remote_addr(&self) -> Option<Arc<dyn Addr>> {
        self.conn.remote_addr()
    }
    fn priority(&self) -> i64 {
        self.conn.priority()
    }
    fn string(&self) -> String {
        self.conn.string()
    }
    fn crypto(&self) -> String {
        self.conn.crypto()
    }
    fn established_at(&self) -> Time {
        self.conn.established_at()
    }
    fn connection_id(&self) -> String {
        self.conn.connection_id()
    }
}

fn encrypt_file_infos(key_gen: &KeyGenerator, files: &mut [FileInfo], folder_key: &Key) {
    for fi in files.iter_mut() {
        *fi = encrypt_file_info(key_gen, fi, folder_key);
    }
}

/// encryptFileInfo encrypts a FileInfo and wraps it into a new fake FileInfo
/// with an encrypted name.
pub(crate) fn encrypt_file_info(
    key_gen: &KeyGenerator,
    fi: &FileInfo,
    folder_key: &Key,
) -> FileInfo {
    let file_key = key_gen.file_key(&fi.name, folder_key);

    // The entire FileInfo is encrypted with a random nonce, and concatenated
    // with that nonce.

    let bs = fi.to_wire(false).encode_to_vec();
    let encrypted_fi = encrypt_bytes(&bs, &file_key);

    // The vector is set to something that is higher than any other version sent
    // previously. We do this because
    // there is no way for the insecure device on the other end to do proper
    // conflict resolution, so they will simply accept and keep whatever is the
    // latest version they see. The secure devices will decrypt the real
    // FileInfo, see the real Version, and act appropriately regardless of what
    // this fake version happens to be.
    // The vector also needs to be deterministic/the same among all trusted
    // devices with the same vector, such that the pulling/remote completion
    // works correctly on the untrusted device(s).

    let mut version = Vector {
        counters: vec![Counter {
            id: ShortID(1),
            value: 0,
        }],
    };
    for counter in &fi.version.counters {
        version.counters[0].value = version.counters[0].value.wrapping_add(counter.value);
    }

    // Construct the fake block list. Each block will be blockOverhead bytes
    // larger than the corresponding real one and have an encrypted hash.
    // Very small blocks will be padded upwards to minPaddedSize.
    //
    // The encrypted hash becomes just a "token" for the data -- it doesn't
    // help verifying it, but it lets the encrypted device do block level
    // diffs and data reuse properly when it gets a new version of a file.

    let mut offset: i64 = 0;
    let mut blocks = Vec::with_capacity(fi.blocks.len());
    for b in &fi.blocks {
        let b_size = b.size.max(MIN_PADDED_SIZE);
        let size = b_size + BLOCK_OVERHEAD;
        let hash = encrypt_block_hash(&b.hash, b.offset, &file_key);
        blocks.push(BlockInfo { hash, offset, size });
        offset += size;
    }

    // Construct the fake FileInfo. This is mostly just a wrapper around the
    // encrypted FileInfo and fake block list. We'll represent symlinks as
    // directories, because they need some sort of on disk representation
    // but have no data outside of the metadata. Deletion and sequence
    // numbering are handled as usual.

    let typ = if fi.r#type != FILE_INFO_TYPE_FILE {
        FILE_INFO_TYPE_DIRECTORY
    } else {
        FILE_INFO_TYPE_FILE
    };
    let mut enc = FileInfo {
        name: encrypt_name(&fi.name, folder_key),
        r#type: typ,
        permissions: 0o644,
        modified_s: 1234567890, // Sat Feb 14 00:31:30 CET 2009
        deleted: fi.deleted,
        version,
        sequence: fi.sequence,
        encrypted: encrypted_fi,
        ..Default::default()
    };
    if fi.is_invalid() {
        enc.local_flags = FLAG_LOCAL_REMOTE_INVALID;
    }
    if typ == FILE_INFO_TYPE_FILE {
        enc.size = offset; // new total file size
        enc.blocks = blocks;
        enc.raw_block_size = (fi.block_size() + BLOCK_OVERHEAD) as i32;
    }

    enc
}

fn encrypt_block_hash(hash: &[u8], offset: i64, file_key: &Key) -> Vec<u8> {
    // The offset goes into the encrypted block hash as additional data,
    // essentially mixing in with the nonce. This means a block hash
    // remains stable for the same data at the same offset, but doesn't
    // reveal the existence of identical data blocks at other offsets.
    let additional = (offset as u64).to_be_bytes();
    encrypt_deterministic(hash, file_key, Some(&additional))
}

fn decrypt_file_infos(
    key_gen: &KeyGenerator,
    files: &mut [FileInfo],
    folder_key: &Key,
) -> Result<(), Error> {
    for fi in files.iter_mut() {
        let dec_fi = decrypt_file_info(key_gen, fi, folder_key)?;
        *fi = dec_fi;
    }
    Ok(())
}

/// DecryptFileInfo extracts the encrypted portion of a FileInfo, decrypts it
/// and returns that.
pub fn decrypt_file_info(
    key_gen: &KeyGenerator,
    fi: &FileInfo,
    folder_key: &Key,
) -> Result<FileInfo, Error> {
    let real_name = decrypt_name(&fi.name, folder_key)?;

    let file_key = key_gen.file_key(&real_name, folder_key);
    let dec = decrypt_bytes(&fi.encrypted, &file_key)?;

    let mut dec_fi = bep::FileInfo::decode(&dec[..]).map_err(proto_error)?;

    // Preserve sequence, which is legitimately controlled by the untrusted device
    dec_fi.sequence = fi.sequence;

    Ok(file_info_from_wire(&dec_fi))
}

/// Go's `base32.HexEncoding.WithPadding(base32.NoPadding)`, which does not
/// reject nonzero trailing bits.
pub(crate) static BASE32_HEX: LazyLock<Encoding> = LazyLock::new(|| {
    let mut spec = BASE32HEX_NOPAD.specification();
    spec.check_trailing_bits = false;
    spec.encoding().expect("valid base32 specification")
});

/// encryptName encrypts the given string in a deterministic manner (the
/// result is always the same for any given string) and encodes it in a
/// filesystem-friendly manner.
pub(crate) fn encrypt_name(name: &str, key: &Key) -> String {
    let enc = encrypt_deterministic(name.as_bytes(), key, None);
    slashify(&BASE32_HEX.encode(&enc))
}

/// decryptName decrypts a string from encryptName
pub(crate) fn decrypt_name(name: &str, key: &Key) -> Result<String, Error> {
    let name = deslashify(name)?;
    let bs = BASE32_HEX.decode(name.as_bytes()).map_err(base32_error)?;
    let dec = decrypt_deterministic(&bs, key, None)?;

    Ok(String::from_utf8_lossy(&dec).into_owned())
}

/// encryptBytes encrypts bytes with a random nonce
pub(crate) fn encrypt_bytes(data: &[u8], key: &Key) -> Vec<u8> {
    let nonce = random_nonce();
    encrypt(data, &nonce, key)
}

static ERR_NOT_AUTHENTIC: LazyLock<Error> =
    LazyLock::new(|| errors::new("miscreant: authentication failed"));

/// miscreant's AEAD with a nonce size of zero passes the (empty) nonce as
/// the last associated data element: `[nonce]` without additional data,
/// `[additional, nonce]` with it.
fn siv_headers(additional_data: Option<&[u8]>) -> Vec<&[u8]> {
    match additional_data {
        None => vec![&[]],
        Some(ad) => vec![ad, &[]],
    }
}

/// encryptDeterministic encrypts bytes using AES-SIV
pub(crate) fn encrypt_deterministic(
    data: &[u8],
    key: &Key,
    additional_data: Option<&[u8]>,
) -> Vec<u8> {
    let mut aead = Aes128Siv::new(key.into());
    match aead.encrypt(siv_headers(additional_data), data) {
        Ok(out) => out,
        Err(err) => panic!("cipher failure: {err}"),
    }
}

/// decryptDeterministic decrypts bytes using AES-SIV
pub(crate) fn decrypt_deterministic(
    data: &[u8],
    key: &Key,
    additional_data: Option<&[u8]>,
) -> Result<Vec<u8>, Error> {
    let mut aead = Aes128Siv::new(key.into());
    aead.decrypt(siv_headers(additional_data), data)
        .map_err(|_| ERR_NOT_AUTHENTIC.clone())
}

fn encrypt(data: &[u8], nonce: &[u8; NONCE_SIZE], key: &Key) -> Vec<u8> {
    let aead = XChaCha20Poly1305::new(key.into());

    // Data is appended to the nonce
    let sealed = match aead.encrypt(XNonce::from_slice(nonce), data) {
        Ok(s) => s,
        Err(err) => panic!("cipher failure: {err}"),
    };
    let mut out = Vec::with_capacity(NONCE_SIZE + sealed.len());
    out.extend_from_slice(nonce);
    out.extend_from_slice(&sealed);
    out
}

static ERR_OPEN: LazyLock<Error> =
    LazyLock::new(|| errors::new("chacha20poly1305: message authentication failed"));

/// DecryptBytes returns the decrypted bytes, or an error if decryption
/// failed.
pub fn decrypt_bytes(data: &[u8], key: &Key) -> Result<Vec<u8>, Error> {
    if (data.len() as i64) < BLOCK_OVERHEAD {
        return Err(errors::new("data too short"));
    }

    let aead = XChaCha20Poly1305::new(key.into());

    aead.decrypt(XNonce::from_slice(&data[..NONCE_SIZE]), &data[NONCE_SIZE..])
        .map_err(|_| ERR_OPEN.clone())
}

/// randomNonce is a normal, cryptographically random nonce
fn random_nonce() -> [u8; NONCE_SIZE] {
    let mut nonce = [0u8; NONCE_SIZE];
    if let Err(err) = rand::read(&mut nonce) {
        panic!("catastrophic randomness failure: {err}");
    }
    nonce
}

/// keysFromPasswords converts a set of folder ID to password into a set of
/// folder ID to encryption key, using our key derivation function.
fn keys_from_passwords(
    key_gen: &KeyGenerator,
    passwords: &HashMap<String, String>,
) -> HashMap<String, Key> {
    passwords
        .iter()
        .map(|(folder, password)| (folder.clone(), key_gen.key_from_password(folder, password)))
        .collect()
}

fn known_bytes(folder_id: &str) -> Vec<u8> {
    format!("syncthing{folder_id}").into_bytes()
}

/// Go's `KeyGenerator`. The caches are LRU caches where Go uses 2Q caches
/// of the same sizes.
pub struct KeyGenerator {
    mut_: Mutex<KeyCaches>,
}

struct KeyCaches {
    folder_keys: LruCache<FolderKeyCacheKey, Key>,
    file_keys: LruCache<FileKeyCacheKey, Key>,
}

pub fn new_key_generator() -> Arc<KeyGenerator> {
    Arc::new(KeyGenerator {
        mut_: Mutex::new(KeyCaches {
            folder_keys: LruCache::new(
                NonZeroUsize::new(FOLDER_KEY_CACHE_ENTRIES).expect("nonzero"),
            ),
            file_keys: LruCache::new(NonZeroUsize::new(FILE_KEY_CACHE_ENTRIES).expect("nonzero")),
        }),
    })
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct FolderKeyCacheKey {
    folder_id: String,
    password: String,
}

impl KeyGenerator {
    /// KeyFromPassword uses key derivation to generate a stronger key from a
    /// probably weak password.
    pub fn key_from_password(&self, folder_id: &str, password: &str) -> Key {
        let cache_key = FolderKeyCacheKey {
            folder_id: folder_id.to_string(),
            password: password.to_string(),
        };
        let mut g = self.mut_.lock();
        if let Some(key) = g.folder_keys.get(&cache_key) {
            return *key;
        }
        // scrypt.Key(password, salt, N=32768, r=8, p=1, keySize)
        let params = scrypt::Params::new(15, 8, 1, KEY_SIZE).expect("valid scrypt parameters");
        let mut key = [0u8; KEY_SIZE];
        if let Err(err) = scrypt::scrypt(
            password.as_bytes(),
            &known_bytes(folder_id),
            &params,
            &mut key,
        ) {
            panic!("key derivation failure: {err}");
        }
        g.folder_keys.put(cache_key, key);
        key
    }
}

static HKDF_SALT: &[u8] = b"syncthing";

#[derive(Clone, PartialEq, Eq, Hash)]
struct FileKeyCacheKey {
    file: String,
    key: Key,
}

impl KeyGenerator {
    pub fn file_key(&self, filename: &str, folder_key: &Key) -> Key {
        let mut g = self.mut_.lock();
        let cache_key = FileKeyCacheKey {
            file: filename.to_string(),
            key: *folder_key,
        };
        if let Some(key) = g.file_keys.get(&cache_key) {
            return *key;
        }
        let mut secret = folder_key.to_vec();
        secret.extend_from_slice(filename.as_bytes());
        let kdf = Hkdf::<Sha256>::new(Some(HKDF_SALT), &secret);
        let mut file_key = [0u8; KEY_SIZE];
        if kdf.expand(&[], &mut file_key).is_err() {
            panic!("hkdf failure");
        }
        g.file_keys.put(cache_key, file_key);
        file_key
    }
}

pub fn password_token(key_gen: &KeyGenerator, folder_id: &str, password: &str) -> Vec<u8> {
    encrypt_deterministic(
        &known_bytes(folder_id),
        &key_gen.key_from_password(folder_id, password),
        None,
    )
}

/// slashify inserts slashes (and file extension) in the string to create an
/// appropriate tree. ABCDEFGH... => A.syncthing-enc/BC/DEFGH... We can use
/// forward slashes here because we're on the outside of native path formats,
/// the slash is the wire format.
fn slashify(s: &str) -> String {
    // We somewhat sloppily assume bytes == characters here, but the only
    // file names we should deal with are those that come from our base32
    // encoding.

    let mut comps: Vec<String> = Vec::with_capacity(s.len() / MAX_PATH_COMPONENT + 3);
    comps.push(format!("{}{}", &s[..1], ENCRYPTED_DIR_EXTENSION));
    let mut s = &s[1..];
    comps.push(s[..2].to_string());
    s = &s[2..];

    while s.len() > MAX_PATH_COMPONENT {
        comps.push(s[..MAX_PATH_COMPONENT].to_string());
        s = &s[MAX_PATH_COMPONENT..];
    }
    if !s.is_empty() {
        comps.push(s.to_string());
    }
    comps.join("/")
}

/// deslashify removes slashes and encrypted file extensions from the string.
/// This is the inverse of slashify().
fn deslashify(s: &str) -> Result<String, Error> {
    if s.is_empty() || !s.as_bytes()[1..].starts_with(ENCRYPTED_DIR_EXTENSION.as_bytes()) {
        return Err(errors::new(format!("invalid encrypted path: {}", quote(s))));
    }
    let s = format!("{}{}", &s[..1], &s[1 + ENCRYPTED_DIR_EXTENSION.len()..]);
    Ok(s.replace('/', ""))
}

struct RawResponse {
    data: Vec<u8>,
}

impl RequestResponse for RawResponse {
    fn data(&self) -> &[u8] {
        &self.data
    }

    fn close(&self) {}
    fn wait(&self) {}
}

/// IsEncryptedParent returns true if the path points at a parent directory of
/// encrypted data, i.e. is not a "real" directory. This is determined by
/// checking for a sentinel string in the path.
pub fn is_encrypted_parent<S: AsRef<str>>(path_components: &[S]) -> bool {
    let l = path_components.len();
    if l == 0 || (l == 2 && path_components[1].as_ref().len() != 2) {
        return false;
    }
    let first = path_components[0].as_ref().as_bytes();
    if first.is_empty() {
        return false;
    }
    if &first[1..] != ENCRYPTED_DIR_EXTENSION.as_bytes() {
        return false;
    }
    if l < 2 {
        return true;
    }
    for comp in &path_components[2..] {
        if comp.as_ref().len() != MAX_PATH_COMPONENT {
            return false;
        }
    }
    true
}

pub(crate) struct FolderKeyRegistry {
    keys: RwLock<HashMap<String, Key>>, // folder ID -> key
}

fn new_folder_key_registry() -> FolderKeyRegistry {
    FolderKeyRegistry {
        keys: RwLock::new(HashMap::new()),
    }
}

impl FolderKeyRegistry {
    fn get(&self, folder: &str) -> Option<Key> {
        self.keys.read().get(folder).copied()
    }

    fn set_passwords(&self, key_gen: &KeyGenerator, passwords: &HashMap<String, String>) {
        *self.keys.write() = keys_from_passwords(key_gen, passwords);
    }
}
