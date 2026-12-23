use crate::{Error, Result};
use chacha20poly1305::{
    aead::{Aead, NewAead},
    ChaCha20Poly1305,
};
use grin_core::global;
use grin_keychain::{mnemonic, ExtKeychain, Keychain};
use grin_util::{secp::key::SecretKey, ToHex, ZeroingString};
use grin_wallet_libwallet::{
    Error as WalletError, NodeClient, WalletBackend, WalletInitStatus, WalletInst, WalletLCProvider,
};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path, sync::Arc};
use zeroize::Zeroizing;

pub(super) struct WalletSeed(Zeroizing<Vec<u8>>);

#[derive(Serialize, Deserialize)]
struct EncryptedSeed {
    encrypted_seed: String,
    salt: String,
    nonce: String,
}

impl WalletSeed {
    pub(super) fn from_mnemonic(phrase: &str) -> Result<Self> {
        let entropy = mnemonic::to_entropy(phrase)
            .map_err(|_| Error::Invalid("invalid wallet recovery phrase"))?;
        Ok(Self(Zeroizing::new(entropy)))
    }

    fn cipher(passphrase: &str, salt: &[u8; 8]) -> ChaCha20Poly1305 {
        // Grin Wallet 5.5.1 uses this exact KDF and nonce/tag format.
        let mut key = Zeroizing::new([0; 32]);
        pbkdf2::pbkdf2::<hmac::Hmac<sha2::Sha512>>(passphrase.as_bytes(), salt, 100, &mut *key);
        ChaCha20Poly1305::new((&*key).into())
    }

    pub(super) fn encrypt(
        &self,
        passphrase: &str,
        salt: [u8; 8],
        nonce: [u8; 12],
    ) -> Result<Vec<u8>> {
        let encrypted_seed = Self::cipher(passphrase, &salt)
            .encrypt((&nonce).into(), self.0.as_slice())
            .map_err(|_| Error::Invalid("wallet seed encryption"))?;
        Ok(serde_json::to_vec_pretty(&EncryptedSeed {
            encrypted_seed: encrypted_seed.to_hex(),
            salt: salt.to_hex(),
            nonce: nonce.to_hex(),
        })?)
    }

    pub(super) fn save(&self, data: &Path, passphrase: &str) -> Result<()> {
        let path = super::seed_path(data);
        let parent = path.parent().ok_or(Error::Invalid("wallet seed path"))?;
        crate::secure_file::create_private_dir(parent)?;
        let bytes = self.encrypt(passphrase, rand::random(), rand::random())?;
        crate::secure_file::publish_atomic(&path, &bytes, false)?;
        crate::secure_file::sync_directory(&super::dir(data))
    }

    fn load(data: &Path, passphrase: &str) -> Result<Self> {
        if !super::exists(data)? {
            return Err(Error::Invalid("Grin wallet seed is missing"));
        }
        let path = super::seed_path(data);
        let bytes = crate::secure_file::read_regular(&path, 4096, false)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if fs::symlink_metadata(&path)
                .is_ok_and(|metadata| metadata.permissions().mode() & 0o077 != 0)
            {
                log::warn!(
                    "wallet.seed is accessible by other users; run `chmod 600 {}`",
                    path.display()
                );
            }
        }
        let encrypted: EncryptedSeed = serde_json::from_slice(&bytes)?;
        let decode = |hex: &str| {
            if !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(Error::Invalid("invalid wallet seed encoding"));
            }
            grin_util::from_hex(hex).map_err(|_| Error::Invalid("invalid wallet seed encoding"))
        };
        let salt = decode(&encrypted.salt)?
            .try_into()
            .map_err(|_| Error::Invalid("invalid wallet seed salt"))?;
        let nonce: [u8; 12] = decode(&encrypted.nonce)?
            .try_into()
            .map_err(|_| Error::Invalid("invalid wallet seed nonce"))?;
        let seed = Self::cipher(passphrase, &salt)
            .decrypt(
                (&nonce).into(),
                decode(&encrypted.encrypted_seed)?.as_slice(),
            )
            .map_err(|_| {
                Error::Invalid("wallet seed decryption failed (is the passphrase correct?)")
            })?;
        Ok(Self(Zeroizing::new(seed)))
    }
}

pub(super) fn mnemonic(data: &Path, passphrase: &str) -> Result<ZeroingString> {
    let seed = WalletSeed::load(data, passphrase)?;
    mnemonic::from_entropy(&seed.0)
        .map(ZeroingString::from)
        .map_err(|_| Error::Invalid("wallet seed has no valid recovery phrase"))
}

pub(crate) type Wallet<C> =
    Arc<grin_util::Mutex<Box<dyn WalletInst<'static, Lifecycle<C>, C, ExtKeychain>>>>;

pub(super) fn open<C: NodeClient + 'static>(
    data: &Path,
    client: C,
    create: bool,
    passphrase: ZeroingString,
) -> Result<Wallet<C>> {
    let directory = super::dir(data).join("wallet_data");
    let directory = directory
        .to_str()
        .ok_or(Error::Invalid("non-UTF8 data directory"))?;
    let seed = if create {
        if super::exists(data)? || fs::read_dir(super::dir(data))?.next().is_some() {
            return Err(Error::Invalid(
                "refusing to create a seed in an existing wallet directory",
            ));
        }
        let seed = WalletSeed(Zeroizing::new(rand::random::<[u8; 32]>().to_vec()));
        seed.save(data, &passphrase)?;
        seed
    } else {
        WalletSeed::load(data, &passphrase)?
    };
    let initialization = if create {
        Some(WalletInitStatus::InitNoScanning)
    } else if !WalletBackend::<C, ExtKeychain>::exists(directory) {
        // A restored seed (or a missing database) needs a full wallet scan.
        Some(WalletInitStatus::InitNeedsScanning)
    } else {
        None
    };
    let mut backend = WalletBackend::new(directory, client)?;
    if let Some(status) = initialization {
        let mut batch = backend.batch_no_mask()?;
        batch.save_init_status(status)?;
        batch.commit()?;
    }
    let keychain =
        ExtKeychain::from_seed(&seed.0, global::is_testnet()).map_err(WalletError::from)?;
    let _ = backend.set_keychain(keychain, false, false)?;
    Ok(Arc::new(grin_util::Mutex::new(Box::new(Lifecycle(
        backend,
    )))))
}

// The SDK's owner and scan APIs access an open wallet through these traits.
// G2Pool manages the seed and lifecycle directly, outside those APIs.
pub(crate) struct Lifecycle<C: NodeClient>(WalletBackend<C, ExtKeychain>);

impl<C: NodeClient + 'static> WalletInst<'static, Self, C, ExtKeychain> for Lifecycle<C> {
    fn lc_provider(&mut self) -> WalletResult<&mut dyn WalletLCProvider<'static, C, ExtKeychain>> {
        Ok(self)
    }
}

type WalletResult<T> = std::result::Result<T, WalletError>;

fn unsupported<T>() -> WalletResult<T> {
    Err(WalletError::Lifecycle(
        "wallet management is handled by G2Pool".into(),
    ))
}

impl<C: NodeClient + 'static> WalletLCProvider<'static, C, ExtKeychain> for Lifecycle<C> {
    fn wallet_inst(&mut self) -> WalletResult<&mut WalletBackend<C, ExtKeychain>> {
        Ok(&mut self.0)
    }

    fn set_top_level_directory(&mut self, _: &str) -> WalletResult<()> {
        unsupported()
    }
    fn get_top_level_directory(&self) -> WalletResult<String> {
        unsupported()
    }
    fn create_config(
        &self,
        _: &global::ChainTypes,
        _: &str,
        _: Option<grin_wallet_config::WalletConfig>,
        _: Option<grin_util::logger::LoggingConfig>,
        _: Option<grin_wallet_config::TorConfig>,
    ) -> WalletResult<()> {
        unsupported()
    }
    fn create_wallet(
        &mut self,
        _: Option<&str>,
        _: Option<ZeroingString>,
        _: usize,
        _: ZeroingString,
        _: bool,
    ) -> WalletResult<()> {
        unsupported()
    }
    fn open_wallet(
        &mut self,
        _: Option<&str>,
        _: ZeroingString,
        _: bool,
        _: bool,
    ) -> WalletResult<Option<SecretKey>> {
        unsupported()
    }
    fn close_wallet(&mut self, _: Option<&str>) -> WalletResult<()> {
        self.0.close()
    }
    fn wallet_exists(&self, _: Option<&str>) -> WalletResult<bool> {
        unsupported()
    }
    fn get_mnemonic(&self, _: Option<&str>, _: ZeroingString) -> WalletResult<ZeroingString> {
        unsupported()
    }
    fn validate_mnemonic(&self, _: ZeroingString) -> WalletResult<()> {
        unsupported()
    }
    fn recover_from_mnemonic(&self, _: ZeroingString, _: ZeroingString) -> WalletResult<()> {
        unsupported()
    }
    fn change_password(
        &self,
        _: Option<&str>,
        _: ZeroingString,
        _: ZeroingString,
    ) -> WalletResult<()> {
        unsupported()
    }
    fn delete_wallet(&self, _: Option<&str>) -> WalletResult<()> {
        unsupported()
    }
}
