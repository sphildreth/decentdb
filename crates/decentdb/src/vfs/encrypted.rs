//! Transparent local-file encryption VFS wrapper.
//!
//! Implements ADR 0174 without changing the logical pager/WAL byte layout.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chacha20::ChaCha20;
use chacha20::cipher::{KeyIvInit, StreamCipher, StreamCipherSeek};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use sha2::{Digest, Sha256};
use std::sync::Mutex;
use zeroize::Zeroize;

use crate::config::{DbEncryptionConfig, EncryptionKdf};
use crate::error::{DbError, Result};

use super::{
    BootstrapSyncReservation, FileKind, OpenMode, Vfs, VfsFile, VfsFileLock, write_all_at,
};

pub(crate) const TDE_MAGIC: &[u8; 8] = b"DDBTDE1\0";

/// Returns whether a physical file starts with a supported TDE magic.
#[must_use]
pub(crate) fn is_tde_magic(bytes: &[u8]) -> bool {
    bytes.starts_with(TDE_MAGIC) || bytes.starts_with(TDE_MAGIC_V2)
}
pub(crate) const TDE_MAGIC_V2: &[u8; 8] = b"DDBTDE2\0";
const TDE_VERSION: u32 = 1;
const TDE_VERSION_V2: u32 = 2;
const TDE_ALGORITHM_CHACHA20_SHA256: u8 = 1;
const TDE_ALGORITHM_XCHACHA20_POLY1305: u8 = 2;
const TDE_BLOCK_SIZE: usize = 4 * 1024;
const TDE_TAG_LEN: u64 = 16;
const TDE_V2_SALT_RANGE: std::ops::Range<usize> = 16..48;
const TDE_V2_FILE_NONCE_RANGE: std::ops::Range<usize> = 48..72;
const TDE_V2_FILE_ID_RANGE: std::ops::Range<usize> = 72..88;
const TDE_V2_PLAINTEXT_LEN_RANGE: std::ops::Range<usize> = 88..96;
const TDE_V2_HEADER_TAG_RANGE: std::ops::Range<usize> = 112..128;
const TDE_V2_HEADER_LEN: usize = 112;
const TDE_V2_KDF_ID: usize = 96;
const TDE_V2_KDF_MEMORY_RANGE: std::ops::Range<usize> = 97..101;
const TDE_V2_KDF_ITERATIONS_RANGE: std::ops::Range<usize> = 101..105;
const TDE_V2_KDF_PARALLELISM_RANGE: std::ops::Range<usize> = 105..109;
const TDE_KDF_RAW_HKDF: u8 = 1;
const TDE_KDF_ARGON2ID: u8 = 2;
const TDE_PREFIX_SIZE: u64 = 128;
const TDE_SALT_LEN: usize = 32;
const TDE_SALT_RANGE: std::ops::Range<usize> = 16..48;
const TDE_VERIFIER_RANGE: std::ops::Range<usize> = 48..80;

#[derive(Clone)]
pub(crate) struct EncryptedVfs {
    inner: Arc<dyn Vfs>,
    config: DbEncryptionConfig,
}

impl EncryptedVfs {
    pub(crate) fn wrap(inner: Arc<dyn Vfs>, config: DbEncryptionConfig) -> Self {
        Self { inner, config }
    }
}

impl fmt::Debug for EncryptedVfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedVfs")
            .field("inner", &self.inner)
            .field("algorithm", &"ChaCha20-SHA256")
            .finish_non_exhaustive()
    }
}

impl Vfs for EncryptedVfs {
    fn open(&self, path: &Path, mode: OpenMode, kind: FileKind) -> Result<Arc<dyn VfsFile>> {
        let file = self.inner.open(path, mode, kind)?;
        let physical_size = file.file_size()?;
        let (prefix, cipher) = match mode {
            OpenMode::CreateNew => initialize_prefix(file.as_ref(), kind, &self.config)?,
            OpenMode::OpenExisting => {
                read_prefix(file.as_ref(), physical_size, kind, &self.config)?
            }
            OpenMode::OpenOrCreate if physical_size == 0 => {
                initialize_prefix(file.as_ref(), kind, &self.config)?
            }
            OpenMode::OpenOrCreate => {
                read_prefix(file.as_ref(), physical_size, kind, &self.config)?
            }
        };
        let _ = prefix;
        Ok(Arc::new(EncryptedVfsFile {
            inner: file,
            path: path.to_path_buf(),
            kind,
            cipher,
        }))
    }

    fn file_exists(&self, path: &Path) -> Result<bool> {
        self.inner.file_exists(path)
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        self.inner.remove_file(path)
    }

    fn canonicalize_path(&self, path: &Path) -> Result<PathBuf> {
        self.inner.canonicalize_path(path)
    }

    fn is_memory(&self) -> bool {
        self.inner.is_memory()
    }

    fn supports_file_locks(&self) -> bool {
        self.inner.supports_file_locks()
    }

    fn concurrent_bootstrap_sync_reservation(
        &self,
    ) -> Option<Box<dyn BootstrapSyncReservation + '_>> {
        self.inner.concurrent_bootstrap_sync_reservation()
    }
}

enum FileCipher {
    Legacy(FileCrypto),
    Aead(AeadFileCipher),
}

#[derive(Clone, Copy)]
struct KdfParams {
    id: u8,
    memory_kib: u32,
    iterations: u32,
    parallelism: u32,
}

impl KdfParams {
    fn from_config(config: &DbEncryptionConfig) -> Self {
        match config.kdf {
            EncryptionKdf::RawHkdf => Self {
                id: TDE_KDF_RAW_HKDF,
                memory_kib: 0,
                iterations: 0,
                parallelism: 0,
            },
            EncryptionKdf::Argon2id {
                memory_kib,
                iterations,
                parallelism,
            } => Self {
                id: TDE_KDF_ARGON2ID,
                memory_kib,
                iterations,
                parallelism,
            },
        }
    }
}

struct AeadFileCipher {
    kind: FileKind,
    salt: [u8; TDE_SALT_LEN],
    kdf: KdfParams,
    file_key: [u8; 32],
    header_key: [u8; 32],
    file_nonce: [u8; 24],
    file_id: [u8; 16],
    plaintext_len: Mutex<u64>,
}

struct EncryptedVfsFile {
    inner: Arc<dyn VfsFile>,
    path: PathBuf,
    kind: FileKind,
    cipher: FileCipher,
}

impl fmt::Debug for EncryptedVfsFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedVfsFile")
            .field("path", &self.path)
            .field("kind", &self.kind)
            .field(
                "algorithm",
                &match self.cipher {
                    FileCipher::Legacy(_) => "ChaCha20-SHA256",
                    FileCipher::Aead(_) => "XChaCha20-Poly1305",
                },
            )
            .finish_non_exhaustive()
    }
}

impl Drop for EncryptedVfsFile {
    fn drop(&mut self) {
        if let FileCipher::Legacy(crypto) = &mut self.cipher {
            crypto.stream_key.zeroize();
            crypto.nonce.zeroize();
        }
    }
}

impl VfsFile for EncryptedVfsFile {
    fn kind(&self) -> FileKind {
        self.kind
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        match &self.cipher {
            FileCipher::Legacy(crypto) => {
                let read = self.inner.read_at(physical_offset(offset)?, buf)?;
                apply_keystream(&crypto.stream_key, &crypto.nonce, offset, &mut buf[..read]);
                Ok(read)
            }
            FileCipher::Aead(crypto) => crypto.read_at(self.inner.as_ref(), offset, buf),
        }
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        match &self.cipher {
            FileCipher::Legacy(crypto) => {
                let mut encrypted = buf.to_vec();
                apply_keystream(&crypto.stream_key, &crypto.nonce, offset, &mut encrypted);
                self.inner.write_at(physical_offset(offset)?, &encrypted)
            }
            FileCipher::Aead(crypto) => crypto.write_at(self.inner.as_ref(), offset, buf),
        }
    }

    fn write_all_at_many(&self, writes: &[(u64, &[u8])]) -> Result<()> {
        match &self.cipher {
            FileCipher::Legacy(crypto) => {
                let mut encrypted = Vec::with_capacity(writes.len());
                for (offset, buf) in writes {
                    let mut bytes = buf.to_vec();
                    apply_keystream(&crypto.stream_key, &crypto.nonce, *offset, &mut bytes);
                    encrypted.push((physical_offset(*offset)?, bytes));
                }
                let refs = encrypted
                    .iter()
                    .map(|(offset, bytes)| (*offset, bytes.as_slice()))
                    .collect::<Vec<_>>();
                self.inner.write_all_at_many(&refs)
            }
            FileCipher::Aead(crypto) => {
                for (offset, buf) in writes {
                    crypto.write_at(self.inner.as_ref(), *offset, buf)?;
                }
                Ok(())
            }
        }
    }

    fn advise_sequential(&self) -> Result<()> {
        self.inner.advise_sequential()
    }

    fn sync_data(&self) -> Result<()> {
        self.inner.sync_data()
    }

    fn sync_metadata(&self) -> Result<()> {
        self.inner.sync_metadata()
    }

    fn file_size(&self) -> Result<u64> {
        match &self.cipher {
            FileCipher::Legacy(_) => Ok(self.inner.file_size()?.saturating_sub(TDE_PREFIX_SIZE)),
            FileCipher::Aead(crypto) => crypto.plaintext_len(),
        }
    }

    fn set_len(&self, len: u64) -> Result<()> {
        match &self.cipher {
            FileCipher::Legacy(_) => self.inner.set_len(physical_offset(len)?),
            FileCipher::Aead(crypto) => crypto.set_len(self.inner.as_ref(), len),
        }
    }

    fn try_lock_range(
        &self,
        offset: u64,
        len: u64,
        exclusive: bool,
    ) -> Result<Option<Box<dyn VfsFileLock>>> {
        match &self.cipher {
            FileCipher::Legacy(_) => {
                self.inner
                    .try_lock_range(physical_offset(offset)?, len, exclusive)
            }
            FileCipher::Aead(crypto) => {
                self.inner
                    .try_lock_range(crypto.physical_offset(offset)?, len, exclusive)
            }
        }
    }
}

#[derive(Clone, Copy)]
#[allow(dead_code)]
struct TdePrefix {
    salt: [u8; TDE_SALT_LEN],
    version: u32,
    file_nonce: Option<[u8; 24]>,
    file_id: Option<[u8; 16]>,
    plaintext_len: u64,
}

struct FileCrypto {
    stream_key: [u8; 32],
    nonce: [u8; 12],
}

impl AeadFileCipher {
    fn new(
        config: &DbEncryptionConfig,
        kind: FileKind,
        salt: &[u8; TDE_SALT_LEN],
        file_id: [u8; 16],
        file_nonce: [u8; 24],
        plaintext_len: u64,
        kdf: KdfParams,
    ) -> Result<Self> {
        let master = derive_v2_master(config.key.expose_secret(), salt, kdf)?;
        let mut file_salt = Vec::with_capacity(48);
        file_salt.extend_from_slice(salt);
        file_salt.extend_from_slice(&file_id);
        let file_key = hkdf_expand(&master, &file_salt, b"decentdb tde v2 file key");
        let header_key = hkdf_expand(&master, &file_salt, b"decentdb tde v2 header key");
        Ok(Self {
            kind,
            salt: *salt,
            kdf,
            file_key,
            header_key,
            file_nonce,
            file_id,
            plaintext_len: Mutex::new(plaintext_len),
        })
    }

    fn plaintext_len(&self) -> Result<u64> {
        self.plaintext_len
            .lock()
            .map(|length| *length)
            .map_err(|_| DbError::internal("encrypted file length lock poisoned"))
    }

    fn set_plaintext_len(&self, value: u64) -> Result<()> {
        *self
            .plaintext_len
            .lock()
            .map_err(|_| DbError::internal("encrypted file length lock poisoned"))? = value;
        Ok(())
    }

    fn physical_offset(&self, logical: u64) -> Result<u64> {
        let block = logical / TDE_BLOCK_SIZE as u64;
        let within = logical % TDE_BLOCK_SIZE as u64;
        let physical = TDE_PREFIX_SIZE
            .checked_add(
                block
                    .checked_mul(TDE_BLOCK_SIZE as u64 + TDE_TAG_LEN)
                    .ok_or_else(|| DbError::internal("encrypted block offset overflow"))?,
            )
            .and_then(|value| value.checked_add(within))
            .ok_or_else(|| DbError::internal("encrypted file offset overflow"))?;
        Ok(physical)
    }

    fn block_nonce(&self, block: u64) -> [u8; 24] {
        let mut nonce = self.file_nonce;
        let index = block.to_le_bytes();
        for (slot, byte) in nonce[..8].iter_mut().zip(index) {
            *slot ^= byte;
        }
        nonce
    }

    fn block_aad(&self, kind: FileKind, block: u64) -> Vec<u8> {
        let mut aad = Vec::with_capacity(25);
        aad.extend_from_slice(&self.file_id);
        aad.push(file_kind_id(kind));
        aad.extend_from_slice(&block.to_le_bytes());
        aad
    }

    fn decrypt_block(
        &self,
        kind: FileKind,
        block: u64,
        ciphertext: &[u8],
    ) -> Result<[u8; TDE_BLOCK_SIZE]> {
        let cipher = XChaCha20Poly1305::new(Key::from_slice(&self.file_key));
        let nonce = self.block_nonce(block);
        let plaintext = cipher
            .decrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: ciphertext,
                    aad: &self.block_aad(kind, block),
                },
            )
            .map_err(|_| DbError::corruption("encrypted block authentication failed"))?;
        if plaintext.len() != TDE_BLOCK_SIZE {
            return Err(DbError::corruption("encrypted block has an invalid size"));
        }
        plaintext
            .try_into()
            .map_err(|_| DbError::corruption("encrypted block has an invalid size"))
    }

    fn encrypt_block(
        &self,
        kind: FileKind,
        block: u64,
        plaintext: &[u8; TDE_BLOCK_SIZE],
    ) -> Result<Vec<u8>> {
        let cipher = XChaCha20Poly1305::new(Key::from_slice(&self.file_key));
        let nonce = self.block_nonce(block);
        cipher
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad: &self.block_aad(kind, block),
                },
            )
            .map_err(|_| DbError::internal("encrypt encrypted block"))
    }

    fn read_block(
        &self,
        inner: &dyn VfsFile,
        kind: FileKind,
        block: u64,
    ) -> Result<[u8; TDE_BLOCK_SIZE]> {
        let physical = TDE_PREFIX_SIZE
            .checked_add(
                block
                    .checked_mul(TDE_BLOCK_SIZE as u64 + TDE_TAG_LEN)
                    .ok_or_else(|| DbError::internal("encrypted block offset overflow"))?,
            )
            .ok_or_else(|| DbError::internal("encrypted block offset overflow"))?;
        let physical_size = inner.file_size()?;
        if physical.saturating_add(TDE_BLOCK_SIZE as u64 + TDE_TAG_LEN) > physical_size {
            return Ok([0u8; TDE_BLOCK_SIZE]);
        }
        let mut ciphertext = vec![0u8; TDE_BLOCK_SIZE + TDE_TAG_LEN as usize];
        super::read_exact_at(inner, physical, &mut ciphertext)?;
        self.decrypt_block(kind, block, &ciphertext)
    }

    fn write_block(
        &self,
        inner: &dyn VfsFile,
        kind: FileKind,
        block: u64,
        plaintext: &[u8; TDE_BLOCK_SIZE],
    ) -> Result<()> {
        let ciphertext = self.encrypt_block(kind, block, plaintext)?;
        let physical = TDE_PREFIX_SIZE
            .checked_add(
                block
                    .checked_mul(TDE_BLOCK_SIZE as u64 + TDE_TAG_LEN)
                    .ok_or_else(|| DbError::internal("encrypted block offset overflow"))?,
            )
            .ok_or_else(|| DbError::internal("encrypted block offset overflow"))?;
        super::write_all_at(inner, physical, &ciphertext)
    }

    fn read_at(&self, inner: &dyn VfsFile, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let length = self.plaintext_len()?;
        if offset >= length || buf.is_empty() {
            return Ok(0);
        }
        let to_read = usize::try_from((length - offset).min(buf.len() as u64)).unwrap_or(buf.len());
        let mut done = 0usize;
        while done < to_read {
            let absolute = offset + done as u64;
            let block = absolute / TDE_BLOCK_SIZE as u64;
            let within = (absolute % TDE_BLOCK_SIZE as u64) as usize;
            let plaintext = self.read_block(inner, self.kind, block)?;
            let available = TDE_BLOCK_SIZE - within;
            let take = (to_read - done).min(available);
            buf[done..done + take].copy_from_slice(&plaintext[within..within + take]);
            done += take;
        }
        Ok(to_read)
    }

    fn write_at(&self, inner: &dyn VfsFile, offset: u64, buf: &[u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut done = 0usize;
        while done < buf.len() {
            let absolute = offset + done as u64;
            let block = absolute / TDE_BLOCK_SIZE as u64;
            let within = (absolute % TDE_BLOCK_SIZE as u64) as usize;
            let take = (buf.len() - done).min(TDE_BLOCK_SIZE - within);
            if within == 0 && take == TDE_BLOCK_SIZE {
                let plaintext: [u8; TDE_BLOCK_SIZE] = buf[done..done + take]
                    .try_into()
                    .map_err(|_| DbError::internal("encrypted block write size mismatch"))?;
                self.write_block(inner, self.kind, block, &plaintext)?;
            } else {
                let mut plaintext = self.read_block(inner, self.kind, block)?;
                plaintext[within..within + take].copy_from_slice(&buf[done..done + take]);
                self.write_block(inner, self.kind, block, &plaintext)?;
            }
            done += take;
        }
        let end = offset.saturating_add(buf.len() as u64);
        if end > self.plaintext_len()? {
            self.set_plaintext_len(end)?;
            self.write_prefix(inner)?;
        }
        Ok(buf.len())
    }

    fn write_prefix(&self, inner: &dyn VfsFile) -> Result<()> {
        let mut prefix = [0u8; TDE_PREFIX_SIZE as usize];
        prefix[..8].copy_from_slice(TDE_MAGIC_V2);
        prefix[8..12].copy_from_slice(&TDE_VERSION_V2.to_le_bytes());
        prefix[12] = file_kind_id(self.kind);
        prefix[13] = TDE_ALGORITHM_XCHACHA20_POLY1305;
        prefix[TDE_V2_SALT_RANGE].copy_from_slice(&self.salt);
        prefix[TDE_V2_FILE_NONCE_RANGE].copy_from_slice(&self.file_nonce);
        prefix[TDE_V2_FILE_ID_RANGE].copy_from_slice(&self.file_id);
        prefix[TDE_V2_PLAINTEXT_LEN_RANGE].copy_from_slice(&self.plaintext_len()?.to_le_bytes());
        prefix[TDE_V2_KDF_ID] = self.kdf.id;
        prefix[TDE_V2_KDF_MEMORY_RANGE].copy_from_slice(&self.kdf.memory_kib.to_le_bytes());
        prefix[TDE_V2_KDF_ITERATIONS_RANGE].copy_from_slice(&self.kdf.iterations.to_le_bytes());
        prefix[TDE_V2_KDF_PARALLELISM_RANGE].copy_from_slice(&self.kdf.parallelism.to_le_bytes());
        self.write_header_tag(&mut prefix)?;
        super::write_all_at(inner, 0, &prefix)
    }

    fn write_header_tag(&self, prefix: &mut [u8; TDE_PREFIX_SIZE as usize]) -> Result<()> {
        let cipher = XChaCha20Poly1305::new(Key::from_slice(&self.header_key));
        let mut nonce = self.file_nonce;
        nonce[0] ^= 0xAA;
        let tag = cipher
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: &[],
                    aad: &prefix[..TDE_V2_HEADER_LEN],
                },
            )
            .map_err(|_| DbError::internal("authenticate TDE header"))?;
        prefix[TDE_V2_HEADER_TAG_RANGE].copy_from_slice(&tag);
        Ok(())
    }

    fn set_len(&self, inner: &dyn VfsFile, len: u64) -> Result<()> {
        let old_len = self.plaintext_len()?;
        self.set_plaintext_len(len)?;
        self.write_prefix(inner)?;
        if len < old_len {
            let new_blocks = len.div_ceil(TDE_BLOCK_SIZE as u64);
            let physical = TDE_PREFIX_SIZE
                .checked_add(
                    new_blocks
                        .checked_mul(TDE_BLOCK_SIZE as u64 + TDE_TAG_LEN)
                        .ok_or_else(|| DbError::internal("encrypted file length overflow"))?,
                )
                .ok_or_else(|| DbError::internal("encrypted file length overflow"))?;
            inner.set_len(physical)?;
        }
        // Growing leaves the physical tail sparse; unwritten blocks decrypt as
        // zeroes on read. Writes extend the file block by block.
        Ok(())
    }
}

fn initialize_prefix(
    file: &dyn VfsFile,
    kind: FileKind,
    config: &DbEncryptionConfig,
) -> Result<(TdePrefix, FileCipher)> {
    let salt = random_salt()?;
    let mut file_nonce = [0u8; 24];
    let mut file_id = [0u8; 16];
    random_bytes(&mut file_nonce)?;
    random_bytes(&mut file_id)?;
    let kdf = KdfParams::from_config(config);
    let aead = AeadFileCipher::new(config, kind, &salt, file_id, file_nonce, 0, kdf)?;
    let mut prefix = [0u8; TDE_PREFIX_SIZE as usize];
    prefix[..8].copy_from_slice(TDE_MAGIC_V2);
    prefix[8..12].copy_from_slice(&TDE_VERSION_V2.to_le_bytes());
    prefix[12] = file_kind_id(kind);
    prefix[13] = TDE_ALGORITHM_XCHACHA20_POLY1305;
    prefix[TDE_V2_SALT_RANGE].copy_from_slice(&salt);
    prefix[TDE_V2_FILE_NONCE_RANGE].copy_from_slice(&file_nonce);
    prefix[TDE_V2_FILE_ID_RANGE].copy_from_slice(&file_id);
    prefix[TDE_V2_PLAINTEXT_LEN_RANGE].copy_from_slice(&0u64.to_le_bytes());
    prefix[TDE_V2_KDF_ID] = kdf.id;
    prefix[TDE_V2_KDF_MEMORY_RANGE].copy_from_slice(&kdf.memory_kib.to_le_bytes());
    prefix[TDE_V2_KDF_ITERATIONS_RANGE].copy_from_slice(&kdf.iterations.to_le_bytes());
    prefix[TDE_V2_KDF_PARALLELISM_RANGE].copy_from_slice(&kdf.parallelism.to_le_bytes());
    aead.write_header_tag(&mut prefix)?;
    write_all_at(file, 0, &prefix)?;
    file.set_len(TDE_PREFIX_SIZE)?;
    Ok((
        TdePrefix {
            salt,
            version: TDE_VERSION_V2,
            file_nonce: Some(file_nonce),
            file_id: Some(file_id),
            plaintext_len: 0,
        },
        FileCipher::Aead(aead),
    ))
}

fn read_prefix(
    file: &dyn VfsFile,
    physical_size: u64,
    expected_kind: FileKind,
    config: &DbEncryptionConfig,
) -> Result<(TdePrefix, FileCipher)> {
    if physical_size < TDE_PREFIX_SIZE {
        return Err(DbError::corruption(format!(
            "{} has a truncated DecentDB TDE prefix",
            file.path().display()
        )));
    }
    let mut prefix = [0_u8; TDE_PREFIX_SIZE as usize];
    super::read_exact_at(file, 0, &mut prefix)?;
    if &prefix[..TDE_MAGIC.len()] == TDE_MAGIC_V2 {
        let version = u32::from_le_bytes(
            prefix[8..12]
                .try_into()
                .map_err(|_| DbError::internal("TDE prefix version slice is invalid"))?,
        );
        if version != TDE_VERSION_V2 {
            return Err(DbError::unsupported_format_version(version));
        }
        if prefix[12] != file_kind_id(expected_kind) {
            return Err(DbError::corruption(format!(
                "{} has a TDE prefix for a different file kind",
                file.path().display()
            )));
        }
        if prefix[13] != TDE_ALGORITHM_XCHACHA20_POLY1305 {
            return Err(DbError::corruption(format!(
                "{} uses an unsupported TDE algorithm",
                file.path().display()
            )));
        }
        let salt: [u8; TDE_SALT_LEN] = prefix[TDE_V2_SALT_RANGE]
            .try_into()
            .map_err(|_| DbError::internal("TDE prefix salt slice is invalid"))?;
        let file_nonce: [u8; 24] = prefix[TDE_V2_FILE_NONCE_RANGE]
            .try_into()
            .map_err(|_| DbError::internal("TDE prefix nonce slice is invalid"))?;
        let file_id: [u8; 16] = prefix[TDE_V2_FILE_ID_RANGE]
            .try_into()
            .map_err(|_| DbError::internal("TDE prefix file-id slice is invalid"))?;
        let plaintext_len = u64::from_le_bytes(
            prefix[TDE_V2_PLAINTEXT_LEN_RANGE]
                .try_into()
                .map_err(|_| DbError::internal("TDE prefix length slice is invalid"))?,
        );
        let kdf = KdfParams {
            id: prefix[TDE_V2_KDF_ID],
            memory_kib: u32::from_le_bytes(
                prefix[TDE_V2_KDF_MEMORY_RANGE]
                    .try_into()
                    .map_err(|_| DbError::internal("TDE KDF memory slice is invalid"))?,
            ),
            iterations: u32::from_le_bytes(
                prefix[TDE_V2_KDF_ITERATIONS_RANGE]
                    .try_into()
                    .map_err(|_| DbError::internal("TDE KDF iterations slice is invalid"))?,
            ),
            parallelism: u32::from_le_bytes(
                prefix[TDE_V2_KDF_PARALLELISM_RANGE]
                    .try_into()
                    .map_err(|_| DbError::internal("TDE KDF parallelism slice is invalid"))?,
            ),
        };
        let aead = AeadFileCipher::new(
            config,
            expected_kind,
            &salt,
            file_id,
            file_nonce,
            plaintext_len,
            kdf,
        )?;
        verify_header_tag(&aead, &prefix, file.path())?;
        return Ok((
            TdePrefix {
                salt,
                version: TDE_VERSION_V2,
                file_nonce: Some(file_nonce),
                file_id: Some(file_id),
                plaintext_len,
            },
            FileCipher::Aead(aead),
        ));
    }
    if &prefix[..TDE_MAGIC.len()] != TDE_MAGIC {
        return Err(DbError::corruption(format!(
            "{} is not encrypted with DecentDB TDE",
            file.path().display()
        )));
    }
    let prefix = decode_prefix(file.path(), &prefix, expected_kind, config)?;
    let crypto = derive_file_crypto(config, expected_kind, &prefix.salt);
    Ok((prefix, FileCipher::Legacy(crypto)))
}

fn verify_header_tag(
    cipher: &AeadFileCipher,
    prefix: &[u8; TDE_PREFIX_SIZE as usize],
    path: &Path,
) -> Result<()> {
    let aead = XChaCha20Poly1305::new(Key::from_slice(&cipher.header_key));
    let mut nonce = cipher.file_nonce;
    nonce[0] ^= 0xAA;
    aead.decrypt(
        XNonce::from_slice(&nonce),
        Payload {
            msg: &prefix[TDE_V2_HEADER_TAG_RANGE],
            aad: &prefix[..TDE_V2_HEADER_LEN],
        },
    )
    .map(|_| ())
    .map_err(|_| {
        DbError::corruption(format!(
            "{} could not be opened with the supplied encryption key or was tampered with",
            path.display()
        ))
    })
}

fn derive_v2_master(ikm: &[u8], salt: &[u8], kdf: KdfParams) -> Result<[u8; 32]> {
    match kdf.id {
        TDE_KDF_RAW_HKDF => Ok(hkdf_expand(ikm, salt, b"decentdb tde v2 master key")),
        TDE_KDF_ARGON2ID => {
            use argon2::{Algorithm, Argon2, Params, Version};
            let params = Params::new(kdf.memory_kib, kdf.iterations, kdf.parallelism, Some(32))
                .map_err(|error| {
                    DbError::internal(format!("invalid Argon2id parameters: {error}"))
                })?;
            let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
            let mut output = [0u8; 32];
            argon
                .hash_password_into(ikm, salt, &mut output)
                .map_err(|error| {
                    DbError::internal(format!("Argon2id derivation failed: {error}"))
                })?;
            Ok(output)
        }
        other => Err(DbError::corruption(format!(
            "unsupported TDE key-derivation id {other}"
        ))),
    }
}

fn hkdf_expand(ikm: &[u8], salt: &[u8], info: &[u8]) -> [u8; 32] {
    let hkdf = Hkdf::<Sha256>::new(Some(salt), ikm);
    let mut output = [0u8; 32];
    hkdf.expand(info, &mut output)
        .expect("HKDF output length is valid");
    output
}

fn random_bytes(output: &mut [u8]) -> Result<()> {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    {
        getrandom::fill(output).map_err(|error| {
            DbError::io(
                "generate DecentDB TDE randomness",
                std::io::Error::other(error.to_string()),
            )
        })?;
        Ok(())
    }
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    {
        let _ = output;
        Err(DbError::internal(
            "creating encrypted databases requires platform randomness",
        ))
    }
}

fn decode_prefix(
    path: &Path,
    prefix: &[u8; TDE_PREFIX_SIZE as usize],
    expected_kind: FileKind,
    config: &DbEncryptionConfig,
) -> Result<TdePrefix> {
    if &prefix[..TDE_MAGIC.len()] != TDE_MAGIC {
        return Err(DbError::corruption(format!(
            "{} is not encrypted with DecentDB TDE",
            path.display()
        )));
    }
    let version = u32::from_le_bytes(
        prefix[8..12]
            .try_into()
            .map_err(|_| DbError::internal("TDE prefix version slice is invalid"))?,
    );
    if version != TDE_VERSION {
        return Err(DbError::unsupported_format_version(version));
    }
    if prefix[12] != file_kind_id(expected_kind) {
        return Err(DbError::corruption(format!(
            "{} has a TDE prefix for a different file kind",
            path.display()
        )));
    }
    if prefix[13] != TDE_ALGORITHM_CHACHA20_SHA256 {
        return Err(DbError::corruption(format!(
            "{} uses an unsupported TDE algorithm",
            path.display()
        )));
    }

    let salt = prefix[TDE_SALT_RANGE]
        .try_into()
        .map_err(|_| DbError::internal("TDE prefix salt slice is invalid"))?;
    let expected = derive_verifier(config, &salt);
    if prefix[TDE_VERIFIER_RANGE] != expected {
        return Err(DbError::corruption(format!(
            "{} could not be opened with the supplied encryption key",
            path.display()
        )));
    }
    Ok(TdePrefix {
        salt,
        version: TDE_VERSION,
        file_nonce: None,
        file_id: None,
        plaintext_len: 0,
    })
}

fn derive_file_crypto(
    config: &DbEncryptionConfig,
    kind: FileKind,
    salt: &[u8; TDE_SALT_LEN],
) -> FileCrypto {
    let mut master = derive_master_key(config);
    let kind = [file_kind_id(kind)];
    let stream_key = sha256_parts(&[
        b"decentdb tde file key v1",
        master.as_slice(),
        salt.as_slice(),
        kind.as_slice(),
    ]);
    let nonce_hash = sha256_parts(&[
        b"decentdb tde nonce v1",
        master.as_slice(),
        salt.as_slice(),
        kind.as_slice(),
    ]);
    master.zeroize();
    let mut nonce = [0_u8; 12];
    nonce.copy_from_slice(&nonce_hash[..12]);
    FileCrypto { stream_key, nonce }
}

fn derive_verifier(config: &DbEncryptionConfig, salt: &[u8; TDE_SALT_LEN]) -> [u8; 32] {
    let mut master = derive_master_key(config);
    let verifier = sha256_parts(&[
        b"decentdb tde verifier v1",
        master.as_slice(),
        salt.as_slice(),
    ]);
    master.zeroize();
    verifier
}

fn derive_master_key(config: &DbEncryptionConfig) -> [u8; 32] {
    sha256_parts(&[b"decentdb tde master key v1", config.key.expose_secret()])
}

fn sha256_parts(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

fn apply_keystream(key: &[u8; 32], nonce: &[u8; 12], offset: u64, bytes: &mut [u8]) {
    if bytes.is_empty() {
        return;
    }
    let mut cipher = ChaCha20::new(key.into(), nonce.into());
    cipher.seek(offset);
    cipher.apply_keystream(bytes);
}

fn physical_offset(logical_offset: u64) -> Result<u64> {
    logical_offset
        .checked_add(TDE_PREFIX_SIZE)
        .ok_or_else(|| DbError::internal("encrypted file offset overflow"))
}

fn file_kind_id(kind: FileKind) -> u8 {
    match kind {
        FileKind::Database => 1,
        FileKind::Wal => 2,
        FileKind::SyncJournal => 3,
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        FileKind::Coordination => 4,
    }
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn random_salt() -> Result<[u8; TDE_SALT_LEN]> {
    let mut salt = [0_u8; TDE_SALT_LEN];
    getrandom::fill(&mut salt).map_err(|error| {
        DbError::io(
            "generate DecentDB TDE salt",
            std::io::Error::other(error.to_string()),
        )
    })?;
    Ok(salt)
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
fn random_salt() -> Result<[u8; TDE_SALT_LEN]> {
    Err(DbError::internal(
        "creating encrypted databases requires platform randomness",
    ))
}
