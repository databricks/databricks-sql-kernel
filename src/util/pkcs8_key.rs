// Copyright (c) 2026 Databricks, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Decryption of password-protected PKCS#8 private keys, shared by JWT client
//! authentication and the mTLS client key.
//!
//! Only PBES2 (PBKDF2 with HMAC-SHA1 or HMAC-SHA2, or scrypt, with AES-CBC)
//! is supported, through the `pkcs8` crate. HMAC-SHA1 is enabled for
//! compatibility with keys OpenSSL and Thrift produce. Legacy PEM encryption
//! (`Proc-Type: 4,ENCRYPTED` with `DEK-Info`) and PBES1 need MD5/DES, which the
//! kernel does not carry.
//!
//! Errors never contain the password or key bytes. Decrypted keys are returned
//! in [`Zeroizing`] buffers.

use std::fmt;

use pkcs8::der::pem::LineEnding;
use pkcs8::{EncryptedPrivateKeyInfo, SecretDocument};
use zeroize::Zeroizing;

use crate::kernel_error::{Error, Result};

/// PEM label for an unencrypted PKCS#8 private key.
pub(crate) const PEM_LABEL_PRIVATE_KEY: &str = "PRIVATE KEY";
/// PEM label for a password-encrypted PKCS#8 private key.
pub(crate) const PEM_LABEL_ENCRYPTED_PRIVATE_KEY: &str = "ENCRYPTED PRIVATE KEY";

/// The command that converts an unsupported encrypted key to a supported one.
const CONVERT_HINT: &str =
    "convert it with `openssl pkcs8 -topk8 -v2 aes-256-cbc -in <key> -out <new key>`";

/// Why an encrypted PKCS#8 PEM could not be decrypted. Callers word their own
/// messages. No variant carries the password or key bytes.
#[derive(Debug)]
pub(crate) enum Pkcs8DecryptError {
    /// The PEM wrapper could not be parsed.
    Pem(pkcs8::der::Error),
    /// The PEM label is not `ENCRYPTED PRIVATE KEY`.
    Label(String),
    /// The `EncryptedPrivateKeyInfo` could not be parsed, for example an
    /// encryption-scheme OID the `pkcs5` crate does not know.
    Structure(pkcs8::Error),
    /// Decryption failed: a wrong password or a scheme `pkcs5` cannot run.
    Decrypt(pkcs8::Error),
    /// The decrypted key could not be re-encoded as PEM.
    Encode(pkcs8::der::Error),
}

impl fmt::Display for Pkcs8DecryptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pem(e) | Self::Encode(e) => write!(f, "{e}"),
            Self::Label(label) => write!(f, "unexpected PEM label '{label}'"),
            Self::Structure(e) | Self::Decrypt(e) => write!(f, "{e}"),
        }
    }
}

/// Decrypt an `ENCRYPTED PRIVATE KEY` PEM with `password` and return the
/// unencrypted PKCS#8 `PRIVATE KEY` PEM.
pub(crate) fn decrypt_pkcs8_pem(
    encrypted_pem: &str,
    password: &str,
) -> std::result::Result<Zeroizing<String>, Pkcs8DecryptError> {
    let (label, doc) = SecretDocument::from_pem(encrypted_pem).map_err(Pkcs8DecryptError::Pem)?;
    if label != PEM_LABEL_ENCRYPTED_PRIVATE_KEY {
        return Err(Pkcs8DecryptError::Label(label.to_string()));
    }
    let encrypted =
        EncryptedPrivateKeyInfo::try_from(doc.as_bytes()).map_err(Pkcs8DecryptError::Structure)?;
    let decrypted = encrypted
        .decrypt(password)
        .map_err(Pkcs8DecryptError::Decrypt)?;
    decrypted
        .to_pem(PEM_LABEL_PRIVATE_KEY, LineEnding::LF)
        .map_err(Pkcs8DecryptError::Encode)
}

/// Prepare the mTLS client key for the TLS backend.
///
/// - An encrypted PKCS#8 key (`BEGIN ENCRYPTED PRIVATE KEY`) is decrypted with
///   `password` and returned as an unencrypted PKCS#8 PEM.
/// - Any other key returns `None`: the caller uses its bytes unchanged, and
///   `password` is ignored, as OpenSSL does.
/// - A missing password, a wrong password, legacy PEM encryption and
///   unsupported schemes are `InvalidArgument`. There is no fallback to
///   connecting without the client certificate.
pub(crate) fn decrypt_client_key_pem(
    key_pem: &[u8],
    password: Option<&str>,
) -> Result<Option<Zeroizing<String>>> {
    if contains(key_pem, b"Proc-Type: 4,ENCRYPTED") || contains(key_pem, b"DEK-Info:") {
        return Err(Error::invalid_argument().message(format!(
            "the mTLS client private key uses legacy PEM encryption (Proc-Type/DEK-Info), \
             which is not supported; only encrypted PKCS#8 (PBES2) keys are; {CONVERT_HINT}"
        )));
    }
    let Some(block) = pem_block(key_pem, PEM_LABEL_ENCRYPTED_PRIVATE_KEY) else {
        return Ok(None);
    };
    let Some(password) = password else {
        return Err(Error::invalid_argument().message(
            "the mTLS client private key is encrypted; set the client key password if \
             supported by your client, or use an unencrypted PKCS#8 private key",
        ));
    };
    let block = std::str::from_utf8(block).map_err(|_| {
        Error::invalid_argument().message("the mTLS client private key PEM is not valid UTF-8")
    })?;
    decrypt_pkcs8_pem(block, password).map(Some).map_err(|e| {
        use pkcs8::pkcs5;
        let message = match &e {
            // A wrong password fails the padding check or, rarely, yields
            // bytes that are not a DER private key. pkcs5 0.7 reports a
            // failed padding check as `EncryptFailed`.
            Pkcs8DecryptError::Decrypt(pkcs8::Error::EncryptedPrivateKey(
                pkcs5::Error::DecryptFailed | pkcs5::Error::EncryptFailed,
            ))
            | Pkcs8DecryptError::Decrypt(pkcs8::Error::Asn1(_)) => {
                "could not decrypt the mTLS client private key; check the client key password"
                    .to_string()
            }
            Pkcs8DecryptError::Decrypt(_) | Pkcs8DecryptError::Structure(_) => format!(
                "the mTLS client private key uses an unsupported encryption scheme ({e}); \
                 only PBES2 with PBKDF2-HMAC-SHA1/SHA-2 or scrypt and AES-CBC is supported; {CONVERT_HINT}"
            ),
            _ => format!("the mTLS client private key is not a valid encrypted PKCS#8 PEM: {e}"),
        };
        Error::invalid_argument().message(message)
    })
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// The first complete PEM block with `label` in `pem`, BEGIN to END line.
fn pem_block<'a>(pem: &'a [u8], label: &str) -> Option<&'a [u8]> {
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let start = pem
        .windows(begin.len())
        .position(|w| w == begin.as_bytes())?;
    let rest = &pem[start..];
    let stop = rest.windows(end.len()).position(|w| w == end.as_bytes())? + end.len();
    Some(&rest[..stop])
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::kernel_error::ErrorCode;
    use pkcs8::der::EncodePem;
    use pkcs8::pkcs5::{self, pbes1, pbes2};

    const PASSWORD: &str = "fixture-client-key-password";

    /// A fresh P-256 PKCS#8 key (unencrypted DER).
    fn key_der() -> Zeroizing<Vec<u8>> {
        Zeroizing::new(rcgen::KeyPair::generate().unwrap().serialize_der())
    }

    /// `der` encrypted with PBES2 PBKDF2-SHA256 + AES-256-CBC, the format
    /// `openssl pkcs8 -topk8 -v2 aes-256-cbc` writes.
    pub(crate) fn encrypt_pbkdf2(der: &[u8], password: &str) -> String {
        let params = pbes2::Parameters::pbkdf2_sha256_aes256cbc(2048, &[7; 16], &[9; 16]).unwrap();
        pkcs8::PrivateKeyInfo::try_from(der)
            .unwrap()
            .encrypt_with_params(params, password)
            .unwrap()
            .to_pem(PEM_LABEL_ENCRYPTED_PRIVATE_KEY, LineEnding::LF)
            .unwrap()
            .to_string()
    }

    fn encrypt_pbkdf2_sha1(der: &[u8], password: &str) -> String {
        let salt = [11; 16];
        let iv = [13; 16];
        let params = pbes2::Parameters {
            kdf: pbes2::Pbkdf2Params {
                salt: &salt,
                iteration_count: 2048,
                key_length: None,
                prf: pbes2::Pbkdf2Prf::HmacWithSha1,
            }
            .into(),
            encryption: pbes2::EncryptionScheme::Aes256Cbc { iv: &iv },
        };
        pkcs8::PrivateKeyInfo::try_from(der)
            .unwrap()
            .encrypt_with_params(params, password)
            .unwrap()
            .to_pem(PEM_LABEL_ENCRYPTED_PRIVATE_KEY, LineEnding::LF)
            .unwrap()
            .to_string()
    }

    fn plain_pem(der: &[u8]) -> String {
        SecretDocument::try_from(der)
            .unwrap()
            .to_pem(PEM_LABEL_PRIVATE_KEY, LineEnding::LF)
            .unwrap()
            .to_string()
    }

    fn err_message(result: Result<Option<Zeroizing<String>>>) -> String {
        let err = result.expect_err("expected an error");
        assert_eq!(err.code, ErrorCode::InvalidArgument, "{err}");
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains(PASSWORD), "password leaked: {shown}");
        err.message
    }

    #[test]
    fn decrypts_pbkdf2_key_to_plain_pkcs8() {
        let der = key_der();
        let pem = encrypt_pbkdf2(&der, PASSWORD);
        let out = decrypt_client_key_pem(pem.as_bytes(), Some(PASSWORD))
            .unwrap()
            .expect("encrypted key is decrypted");
        assert_eq!(out.as_str(), plain_pem(&der));
    }

    #[test]
    fn decrypts_pbkdf2_hmac_sha1_key() {
        let der = key_der();
        let pem = encrypt_pbkdf2_sha1(&der, PASSWORD);
        let out = decrypt_client_key_pem(pem.as_bytes(), Some(PASSWORD))
            .unwrap()
            .expect("SHA-1 PBKDF2 key is decrypted");
        assert_eq!(out.as_str(), plain_pem(&der));
    }

    #[test]
    fn decrypts_scrypt_key() {
        let der = key_der();
        let pem = pkcs8::PrivateKeyInfo::try_from(der.as_slice())
            .unwrap()
            .encrypt(rsa::rand_core::OsRng, PASSWORD)
            .unwrap()
            .to_pem(PEM_LABEL_ENCRYPTED_PRIVATE_KEY, LineEnding::LF)
            .unwrap();
        let out = decrypt_client_key_pem(pem.as_bytes(), Some(PASSWORD))
            .unwrap()
            .unwrap();
        assert_eq!(out.as_str(), plain_pem(&der));
    }

    #[test]
    fn finds_the_key_block_inside_a_combined_cert_and_key_file() {
        let der = key_der();
        let combined = format!(
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n{}",
            encrypt_pbkdf2(&der, PASSWORD)
        );
        let out = decrypt_client_key_pem(combined.as_bytes(), Some(PASSWORD))
            .unwrap()
            .unwrap();
        assert_eq!(out.as_str(), plain_pem(&der));
    }

    #[test]
    fn wrong_password_is_invalid_argument_without_secrets() {
        let pem = encrypt_pbkdf2(&key_der(), "another-password");
        let message = err_message(decrypt_client_key_pem(pem.as_bytes(), Some(PASSWORD)));
        assert!(
            message.contains("could not decrypt the mTLS client private key"),
            "{message}"
        );
    }

    #[test]
    fn missing_password_suggests_an_alternative_for_bindings_without_the_option() {
        let pem = encrypt_pbkdf2(&key_der(), PASSWORD);
        let message = err_message(decrypt_client_key_pem(pem.as_bytes(), None));
        assert!(message.contains("is encrypted"), "{message}");
        assert!(
            message.contains("client key password if supported"),
            "{message}"
        );
        assert!(
            message.contains("use an unencrypted PKCS#8 private key"),
            "{message}"
        );
        assert!(
            !message.contains("TlsConfig.client_key_password"),
            "{message}"
        );
    }

    #[test]
    fn unencrypted_key_ignores_the_password() {
        let pem = plain_pem(&key_der());
        assert!(decrypt_client_key_pem(pem.as_bytes(), Some(PASSWORD))
            .unwrap()
            .is_none());
        assert!(decrypt_client_key_pem(pem.as_bytes(), None)
            .unwrap()
            .is_none());
    }

    #[test]
    fn legacy_dek_info_pem_is_rejected_with_conversion_hint() {
        // Header-only fixture: the FIPS build host cannot generate a real
        // MD5-KDF key, and detection needs only the headers.
        let label = format!("RSA {}", PEM_LABEL_PRIVATE_KEY);
        let pem = format!(
            "-----BEGIN {label}-----\nProc-Type: 4,ENCRYPTED\n\
             DEK-Info: AES-256-CBC,00112233445566778899AABBCCDDEEFF\n\nAAAA\n-----END {label}-----\n"
        );
        for password in [Some(PASSWORD), None] {
            let message = err_message(decrypt_client_key_pem(pem.as_bytes(), password));
            assert!(message.contains("legacy PEM encryption"), "{message}");
            assert!(
                message.contains("openssl pkcs8 -topk8 -v2 aes-256-cbc"),
                "{message}"
            );
        }
    }

    #[test]
    fn pbes1_pkcs8_is_rejected_with_conversion_hint() {
        let alg = pbes1::Algorithm {
            encryption: pbes1::EncryptionScheme::PbeWithMd5AndDesCbc,
            parameters: pbes1::Parameters {
                salt: [1; 8],
                iteration_count: 2048,
            },
        };
        let info = EncryptedPrivateKeyInfo {
            encryption_algorithm: pkcs5::EncryptionScheme::Pbes1(alg),
            encrypted_data: &[0; 32],
        };
        let pem = info.to_pem(LineEnding::LF).unwrap();
        let message = err_message(decrypt_client_key_pem(pem.as_bytes(), Some(PASSWORD)));
        assert!(
            message.contains("unsupported encryption scheme"),
            "{message}"
        );
        assert!(
            message.contains("openssl pkcs8 -topk8 -v2 aes-256-cbc"),
            "{message}"
        );
    }
}
