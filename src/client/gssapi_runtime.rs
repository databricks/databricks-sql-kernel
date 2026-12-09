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

//! MIT Kerberos GSSAPI loaded at run time on Linux only.
//!
//! `libgssapi_krb5.so.2` is opened with `dlopen` the first time a Negotiate
//! token is needed, never at load time. A binary built with the
//! `proxy-negotiate` feature therefore has no `NEEDED` entry for it: it loads
//! and runs on a machine without MIT Kerberos, and only
//! `ProxyAuth::Negotiate` fails there, closed, with an install hint.
//!
//! The calls are the ones `cross-krb5` makes on Unix: the default initiator
//! credential for the krb5 mechanism, the target imported as a krb5 principal
//! name and canonicalized, and the first `gss_init_sec_context` token (raw
//! krb5, with integrity, mutual authentication and confidentiality
//! requested). Errors read like libgssapi's: the major status text, then the
//! minor status in parentheses. Non-Linux platforms keep linking through
//! `cross-krb5`: GSS.framework on macOS, SSPI on Windows, and system GSSAPI on
//! other Unix (including BSDs, illumos and Android).

use std::ffi::{c_int, c_void, CStr};
use std::ptr;
use std::sync::OnceLock;

/// The MIT GSSAPI library: package `libgssapi-krb5-2` on Debian and Ubuntu,
/// `krb5-libs` on RHEL and Fedora.
const LIBRARY: &CStr = c"libgssapi_krb5.so.2";

type OmUint32 = u32;
type GssName = *mut c_void;
type GssCtx = *mut c_void;
type GssCred = *mut c_void;

/// `gss_buffer_desc`.
#[repr(C)]
struct Buffer {
    length: usize,
    value: *mut c_void,
}

/// `gss_OID_desc`.
#[repr(C)]
struct Oid {
    length: OmUint32,
    elements: *mut c_void,
}

/// `gss_OID_set_desc`.
#[repr(C)]
struct OidSet {
    count: usize,
    elements: *mut Oid,
}

/// The krb5 mechanism, 1.2.840.113554.1.2.2 (`gss_mech_krb5`).
const KRB5_MECH: &[u8] = b"\x2a\x86\x48\x86\xf7\x12\x01\x02\x02";
/// The krb5 principal name type, 1.2.840.113554.1.2.2.1
/// (`GSS_KRB5_NT_PRINCIPAL_NAME`).
const KRB5_NT_PRINCIPAL_NAME: &[u8] = b"\x2a\x86\x48\x86\xf7\x12\x01\x02\x02\x01";

const GSS_C_INDEFINITE: OmUint32 = 0xffff_ffff;
const GSS_C_INITIATE: c_int = 1;
const GSS_C_GSS_CODE: c_int = 1;
const GSS_C_MECH_CODE: c_int = 2;
const GSS_C_MUTUAL_FLAG: OmUint32 = 2;
const GSS_C_CONF_FLAG: OmUint32 = 16;
const GSS_C_INTEG_FLAG: OmUint32 = 32;
const GSS_S_COMPLETE: OmUint32 = 0;
const GSS_S_CONTINUE_NEEDED: OmUint32 = 1;
/// The calling-error and routine-error bits of a major status (RFC 2744
/// `GSS_ERROR`); the low 16 bits are supplementary information.
const GSS_ERROR_BITS: OmUint32 = 0xffff_0000;

// C signatures from RFC 2744 and MIT's gssapi.h.
type AcquireCred = unsafe extern "C" fn(
    *mut OmUint32,
    GssName,
    OmUint32,
    *mut OidSet,
    c_int,
    *mut GssCred,
    *mut *mut OidSet,
    *mut OmUint32,
) -> OmUint32;
type ReleaseCred = unsafe extern "C" fn(*mut OmUint32, *mut GssCred) -> OmUint32;
type ImportName =
    unsafe extern "C" fn(*mut OmUint32, *mut Buffer, *mut Oid, *mut GssName) -> OmUint32;
type CanonicalizeName =
    unsafe extern "C" fn(*mut OmUint32, GssName, *mut Oid, *mut GssName) -> OmUint32;
type ReleaseName = unsafe extern "C" fn(*mut OmUint32, *mut GssName) -> OmUint32;
type InitSecContext = unsafe extern "C" fn(
    *mut OmUint32,
    GssCred,
    *mut GssCtx,
    GssName,
    *mut Oid,
    OmUint32,
    OmUint32,
    *mut c_void,
    *mut Buffer,
    *mut *mut Oid,
    *mut Buffer,
    *mut OmUint32,
    *mut OmUint32,
) -> OmUint32;
type DeleteSecContext = unsafe extern "C" fn(*mut OmUint32, *mut GssCtx, *mut Buffer) -> OmUint32;
type ReleaseBuffer = unsafe extern "C" fn(*mut OmUint32, *mut Buffer) -> OmUint32;
type DisplayStatus = unsafe extern "C" fn(
    *mut OmUint32,
    OmUint32,
    c_int,
    *mut Oid,
    *mut OmUint32,
    *mut Buffer,
) -> OmUint32;

/// The GSSAPI functions this module calls. The library handle is never
/// closed, so the pointers stay valid for the life of the process.
struct Gss {
    acquire_cred: AcquireCred,
    release_cred: ReleaseCred,
    import_name: ImportName,
    canonicalize_name: CanonicalizeName,
    release_name: ReleaseName,
    init_sec_context: InitSecContext,
    delete_sec_context: DeleteSecContext,
    release_buffer: ReleaseBuffer,
    display_status: DisplayStatus,
}

/// The library, opened on first use and kept for the life of the process. A
/// failed load is not kept: the next Negotiate attempt tries again, so
/// installing MIT Kerberos takes effect without restarting the host.
static GSS: OnceLock<Gss> = OnceLock::new();

fn library() -> Result<&'static Gss, String> {
    if let Some(gss) = GSS.get() {
        return Ok(gss);
    }
    let gss = load(LIBRARY)?;
    // If a concurrent first load wins, its functions are kept and this copy
    // is dropped; the extra library reference it took is harmless.
    Ok(GSS.get_or_init(|| gss))
}

/// The text of the last `dlopen` / `dlsym` failure on this thread.
fn dl_error() -> String {
    // SAFETY: `dlerror` returns NULL or a NUL-terminated string that stays
    // valid until the next dl* call on this thread; it is copied at once.
    unsafe {
        let message = libc::dlerror();
        if message.is_null() {
            "unknown error".to_string()
        } else {
            CStr::from_ptr(message).to_string_lossy().into_owned()
        }
    }
}

fn load(library: &CStr) -> Result<Gss, String> {
    let name = library.to_string_lossy();
    // SAFETY: `library` is NUL-terminated. Loading runs the library's
    // initializers, as linking it at load time did.
    let handle = unsafe { libc::dlopen(library.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
    if handle.is_null() {
        return Err(format!(
            "MIT Kerberos (GSSAPI) is not installed or could not be loaded: {}. Install \
             libgssapi-krb5-2 (Debian, Ubuntu) or krb5-libs (RHEL, Fedora)",
            dl_error()
        ));
    }
    let symbol = |symbol: &CStr| {
        // SAFETY: `handle` is a live handle and `symbol` is NUL-terminated.
        let address = unsafe { libc::dlsym(handle, symbol.as_ptr()) };
        if address.is_null() {
            Err(format!(
                "{name} has no {}: {}",
                symbol.to_string_lossy(),
                dl_error()
            ))
        } else {
            Ok(address)
        }
    };
    let resolve = || -> Result<Gss, String> {
        // SAFETY: each address is the MIT GSSAPI function of that name, and
        // each target type is that function's C signature (RFC 2744).
        unsafe {
            Ok(Gss {
                acquire_cred: std::mem::transmute::<*mut c_void, AcquireCred>(symbol(
                    c"gss_acquire_cred",
                )?),
                release_cred: std::mem::transmute::<*mut c_void, ReleaseCred>(symbol(
                    c"gss_release_cred",
                )?),
                import_name: std::mem::transmute::<*mut c_void, ImportName>(symbol(
                    c"gss_import_name",
                )?),
                canonicalize_name: std::mem::transmute::<*mut c_void, CanonicalizeName>(symbol(
                    c"gss_canonicalize_name",
                )?),
                release_name: std::mem::transmute::<*mut c_void, ReleaseName>(symbol(
                    c"gss_release_name",
                )?),
                init_sec_context: std::mem::transmute::<*mut c_void, InitSecContext>(symbol(
                    c"gss_init_sec_context",
                )?),
                delete_sec_context: std::mem::transmute::<*mut c_void, DeleteSecContext>(symbol(
                    c"gss_delete_sec_context",
                )?),
                release_buffer: std::mem::transmute::<*mut c_void, ReleaseBuffer>(symbol(
                    c"gss_release_buffer",
                )?),
                display_status: std::mem::transmute::<*mut c_void, DisplayStatus>(symbol(
                    c"gss_display_status",
                )?),
            })
        }
    };
    resolve().inspect_err(|_| {
        // SAFETY: nothing from this handle escapes when resolving fails.
        unsafe { libc::dlclose(handle) };
    })
}

/// An OID over static bytes. GSSAPI takes `gss_OID` as non-const for
/// historical reasons but only reads it.
fn oid(bytes: &'static [u8]) -> Oid {
    Oid {
        length: bytes.len() as OmUint32,
        elements: bytes.as_ptr() as *mut c_void,
    }
}

/// A buffer GSSAPI allocated, released on drop.
struct Output<'a> {
    gss: &'a Gss,
    buffer: Buffer,
}

impl<'a> Output<'a> {
    fn new(gss: &'a Gss) -> Self {
        Output {
            gss,
            buffer: Buffer {
                length: 0,
                value: ptr::null_mut(),
            },
        }
    }

    fn bytes(&self) -> &[u8] {
        if self.buffer.value.is_null() {
            return &[];
        }
        // SAFETY: GSSAPI filled `buffer` with `length` bytes at `value`;
        // they stay valid until the buffer is released on drop.
        unsafe { std::slice::from_raw_parts(self.buffer.value as *const u8, self.buffer.length) }
    }
}

impl Drop for Output<'_> {
    fn drop(&mut self) {
        if !self.buffer.value.is_null() {
            let mut minor = 0;
            // SAFETY: the buffer came from GSSAPI and is released once.
            unsafe { (self.gss.release_buffer)(&mut minor, &mut self.buffer) };
        }
    }
}

/// A credential handle, released on drop.
struct Cred<'a> {
    gss: &'a Gss,
    handle: GssCred,
}

impl Drop for Cred<'_> {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            let mut minor = 0;
            // SAFETY: the handle came from `gss_acquire_cred` and is released once.
            unsafe { (self.gss.release_cred)(&mut minor, &mut self.handle) };
        }
    }
}

/// A name handle, released on drop.
struct Name<'a> {
    gss: &'a Gss,
    handle: GssName,
}

impl Drop for Name<'_> {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            let mut minor = 0;
            // SAFETY: the handle came from GSSAPI and is released once.
            unsafe { (self.gss.release_name)(&mut minor, &mut self.handle) };
        }
    }
}

/// A security context, deleted on drop (no output token).
struct Context<'a> {
    gss: &'a Gss,
    handle: GssCtx,
}

impl Drop for Context<'_> {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            let mut minor = 0;
            // SAFETY: the handle came from `gss_init_sec_context` and is
            // deleted once; a NULL output token is allowed.
            unsafe { (self.gss.delete_sec_context)(&mut minor, &mut self.handle, ptr::null_mut()) };
        }
    }
}

/// The parts of a status code's text (`gss_display_status` may return more
/// than one).
fn status_parts(gss: &Gss, code: OmUint32, kind: c_int) -> Vec<String> {
    let mut parts = Vec::new();
    let mut message_context: OmUint32 = 0;
    // Bounded, in case a library never clears `message_context`.
    for _ in 0..8 {
        let mut minor = 0;
        let mut text = Output::new(gss);
        // SAFETY: all pointers are to live locals; a NULL mechanism selects
        // the default one, as libgssapi does.
        let major = unsafe {
            (gss.display_status)(
                &mut minor,
                code,
                kind,
                ptr::null_mut(),
                &mut message_context,
                &mut text.buffer,
            )
        };
        if major != GSS_S_COMPLETE && major != GSS_S_CONTINUE_NEEDED {
            parts.push(format!("unknown GSSAPI status code {code}"));
            break;
        }
        parts.push(String::from_utf8_lossy(text.bytes()).into_owned());
        if message_context == 0 {
            break;
        }
    }
    parts
}

/// `Err` with libgssapi's message format when `major` is an error.
fn check(gss: &Gss, major: OmUint32, minor: OmUint32) -> Result<(), String> {
    if major & GSS_ERROR_BITS == 0 {
        return Ok(());
    }
    let mut message = status_parts(gss, major, GSS_C_GSS_CODE).concat();
    for part in status_parts(gss, minor, GSS_C_MECH_CODE) {
        message.push_str(&format!(" ({part})"));
    }
    Err(message)
}

/// The first Kerberos token for `target` (`service/host[@realm]`), with the
/// ambient credentials (the credential cache). Loads the library on first
/// use. Blocking: GSSAPI may contact the KDC.
pub(crate) fn initial_token(target: &str) -> Result<Vec<u8>, String> {
    let gss = library()?;
    let mut mech = oid(KRB5_MECH);
    let mech_ptr: *mut Oid = &mut mech;
    let mut minor = 0;

    let mut mechs = OidSet {
        count: 1,
        elements: mech_ptr,
    };
    let mut cred = Cred {
        gss,
        handle: ptr::null_mut(),
    };
    // SAFETY: all pointers are to live locals; a NULL desired name means
    // the default principal, and NULL outputs are optional (RFC 2744).
    let major = unsafe {
        (gss.acquire_cred)(
            &mut minor,
            ptr::null_mut(),
            GSS_C_INDEFINITE,
            &mut mechs,
            GSS_C_INITIATE,
            &mut cred.handle,
            ptr::null_mut(),
            ptr::null_mut(),
        )
    };
    check(gss, major, minor)?;

    let mut input = Buffer {
        length: target.len(),
        value: target.as_ptr() as *mut c_void,
    };
    let mut name_type = oid(KRB5_NT_PRINCIPAL_NAME);
    let mut name = Name {
        gss,
        handle: ptr::null_mut(),
    };
    // SAFETY: `input` covers `target`'s bytes, which GSSAPI copies and does
    // not write; the other pointers are to live locals.
    let major =
        unsafe { (gss.import_name)(&mut minor, &mut input, &mut name_type, &mut name.handle) };
    check(gss, major, minor)?;

    let mut canonical = Name {
        gss,
        handle: ptr::null_mut(),
    };
    // SAFETY: `name.handle` is a live name; the other pointers are to live locals.
    let major = unsafe {
        (gss.canonicalize_name)(&mut minor, name.handle, mech_ptr, &mut canonical.handle)
    };
    check(gss, major, minor)?;

    let mut context = Context {
        gss,
        handle: ptr::null_mut(),
    };
    let mut token = Output::new(gss);
    // SAFETY: the credential and name handles are live; no channel bindings,
    // no input token (the first call), and the optional outputs are NULL.
    let major = unsafe {
        (gss.init_sec_context)(
            &mut minor,
            cred.handle,
            &mut context.handle,
            canonical.handle,
            mech_ptr,
            GSS_C_MUTUAL_FLAG | GSS_C_CONF_FLAG | GSS_C_INTEG_FLAG,
            GSS_C_INDEFINITE,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut token.buffer,
            ptr::null_mut(),
            ptr::null_mut(),
        )
    };
    check(gss, major, minor)?;
    match token.bytes() {
        [] => Err("expected token".to_string()),
        bytes => Ok(bytes.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Called by the tests that need MIT GSSAPI when it did not load. They skip
    /// by default. With `KERNEL_REQUIRE_GSSAPI` set (CI does this) a missing
    /// library fails the test, so the skip cannot hide a broken loader.
    fn skip_without_gssapi(error: &str) {
        assert!(
            std::env::var_os("KERNEL_REQUIRE_GSSAPI").is_none(),
            "KERNEL_REQUIRE_GSSAPI is set but MIT GSSAPI did not load: {error}"
        );
        eprintln!("skipped: {error}");
    }

    #[test]
    fn missing_library_fails_with_an_install_hint() {
        let err = load(c"libdatabricks-no-such-gssapi.so.2")
            .err()
            .expect("a library that does not exist must not load");
        assert!(
            err.contains("MIT Kerberos (GSSAPI) is not installed"),
            "{err}"
        );
        assert!(err.contains("libdatabricks-no-such-gssapi.so.2"), "{err}");
        assert!(err.contains("libgssapi-krb5-2"), "{err}");
        assert!(err.contains("krb5-libs"), "{err}");
    }

    /// With the library present, a token for a principal in a realm that does
    /// not exist fails, and the error carries the major and minor status text.
    /// Skipped where MIT Kerberos is not installed, unless `KERNEL_REQUIRE_GSSAPI` is set.
    #[test]
    fn token_failure_reports_gssapi_status() {
        if let Err(e) = library() {
            skip_without_gssapi(&e);
            return;
        }
        let err = initial_token("HTTP/proxy.invalid@DATABRICKS-KERNEL-TEST.INVALID")
            .expect_err("no credentials or KDC exist for this realm");
        assert!(!err.is_empty());
        assert!(
            err.contains(" ("),
            "major status, then the minor in parentheses: {err}"
        );
        assert!(!err.contains("unknown GSSAPI status code"), "{err}");
    }

    const TEST_REALM: &str = "KERNEL-TEST.INVALID";
    const CACHE_TEST_CHILD: &str = "DATABRICKS_KERNEL_GSSAPI_CACHE_TEST_CHILD";

    /// DER with lengths sufficient for these small, synthetic tickets.
    fn der(tag: u8, bytes: &[u8]) -> Vec<u8> {
        let mut result = vec![tag];
        if bytes.len() < 128 {
            result.push(bytes.len() as u8);
        } else if bytes.len() < 256 {
            result.extend([0x81, bytes.len() as u8]);
        } else {
            let length = u16::try_from(bytes.len()).expect("small test ticket");
            result.push(0x82);
            result.extend(length.to_be_bytes());
        }
        result.extend(bytes);
        result
    }

    fn der_integer(value: u8) -> Vec<u8> {
        der(0x02, &[value])
    }

    fn fake_ticket(components: &[&[u8]]) -> Vec<u8> {
        let names = components
            .iter()
            .flat_map(|name| der(0x1b, name))
            .collect::<Vec<_>>();
        let principal = der(
            0x30,
            &[der(0xa0, &der_integer(2)), der(0xa1, &der(0x30, &names))].concat(),
        );
        // AES256 ciphertext is deliberately fake: an initiator copies the
        // ticket into its AP-REQ without decrypting it. No real credentials.
        let encrypted = der(
            0x30,
            &[
                der(0xa0, &der_integer(18)),
                der(0xa1, &der_integer(1)),
                der(0xa2, &der(0x04, &[0x55; 96])),
            ]
            .concat(),
        );
        der(
            0x61,
            &der(
                0x30,
                &[
                    der(0xa0, &der_integer(5)),
                    der(0xa1, &der(0x1b, TEST_REALM.as_bytes())),
                    der(0xa2, &principal),
                    der(0xa3, &encrypted),
                ]
                .concat(),
            ),
        )
    }

    fn counted(bytes: &[u8]) -> Vec<u8> {
        let mut result = u32::try_from(bytes.len()).unwrap().to_be_bytes().to_vec();
        result.extend(bytes);
        result
    }

    fn cache_principal(kind: u32, components: &[&[u8]]) -> Vec<u8> {
        let mut result = kind.to_be_bytes().to_vec();
        result.extend(u32::try_from(components.len()).unwrap().to_be_bytes());
        result.extend(counted(TEST_REALM.as_bytes()));
        for name in components {
            result.extend(counted(name));
        }
        result
    }

    fn cached_credential(now: u32, server_kind: u32, server: &[&[u8]]) -> Vec<u8> {
        let mut result = cache_principal(1, &[b"kernel-test"]);
        result.extend(cache_principal(server_kind, server));
        result.extend(18_u16.to_be_bytes()); // AES256 session key type.
        result.extend(counted(&[0x42; 32])); // Synthetic session key.
        for time in [now - 60, now - 60, now + 36_000, 0] {
            result.extend(time.to_be_bytes());
        }
        result.push(0); // Not an SKEY ticket.
        result.extend(0x40e1_0000_u32.to_be_bytes()); // Ticket flags.
        result.extend(0_u32.to_be_bytes()); // No addresses.
        result.extend(0_u32.to_be_bytes()); // No authdata.
        result.extend(counted(&fake_ticket(server)));
        result.extend(counted(&[])); // No second ticket.
        result
    }

    /// FILE v4 cache: a default client, a fake TGT and a cached HTTP ticket.
    /// MIT can create an AP-REQ locally; the fake ticket needs no KDC or keytab.
    fn write_test_cache(path: &std::path::Path) {
        let now = u32::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap();
        let mut cache = Vec::new();
        cache.extend(0x0504_u16.to_be_bytes());
        cache.extend(12_u16.to_be_bytes()); // Header length.
        cache.extend(1_u16.to_be_bytes()); // Time-offset header tag.
        cache.extend(8_u16.to_be_bytes());
        cache.extend([0; 8]); // No clock offset.
        cache.extend(cache_principal(1, &[b"kernel-test"]));
        cache.extend(cached_credential(
            now,
            2,
            &[b"krbtgt", TEST_REALM.as_bytes()],
        ));
        cache.extend(cached_credential(now, 1, &[b"HTTP", b"proxy.test"]));
        std::fs::write(path, cache).unwrap();
    }

    fn assert_ap_req(token: &[u8]) {
        // RFC 2743 InitialContextToken: 0x60, DER length, krb5 OID,
        // RFC 4121 TOK_ID 01 00, then the AP-REQ application tag (0x6e).
        assert!(token.len() > 2, "missing GSSAPI token framing");
        assert!(token[0] == 0x60, "expected InitialContextToken");
        let (length, offset) = if token[1] < 128 {
            (usize::from(token[1]), 2)
        } else {
            let count = usize::from(token[1] & 0x7f);
            assert!(count > 0 && count <= std::mem::size_of::<usize>());
            let end = 2 + count;
            assert!(token.len() >= end, "truncated DER length");
            let length = token[2..end]
                .iter()
                .fold(0_usize, |n, byte| (n << 8) | usize::from(*byte));
            (length, end)
        };
        assert!(
            token.len() - offset == length,
            "incorrect GSSAPI token length"
        );
        let prefix = [&[0x06, 0x09], KRB5_MECH, &[0x01, 0x00, 0x6e]].concat();
        assert!(
            token[offset..].starts_with(&prefix),
            "expected krb5 OID and AP-REQ TOK_ID"
        );
    }

    fn check_cached_token_and_header() {
        use crate::client::proxy_negotiate::NegotiateSource;
        use crate::config::ProxyAuth;
        use crate::kernel_error::ErrorCode;
        use base64::Engine;

        let token = initial_token(&format!("HTTP/proxy.test@{TEST_REALM}"))
            .expect("the cached service ticket must create a token without a KDC");
        assert_ap_req(&token);
        let auth = ProxyAuth::Negotiate {
            service: None,
            host: None,
            realm: Some(TEST_REALM.to_string()),
        };
        let source = NegotiateSource::resolve(Some("http://proxy.test:3128"), None, None, &auth)
            .unwrap()
            .unwrap();
        let header = source
            .header()
            .expect("the cached service ticket must create a header");
        assert!(header.is_sensitive(), "Negotiate header must be sensitive");
        assert!(
            format!("{header:?}") == "Sensitive",
            "header Debug must hide the token"
        );
        let encoded = header
            .to_str()
            .unwrap()
            .strip_prefix("Negotiate ")
            .expect("the header must use the Negotiate scheme");
        let header_token = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap();
        assert_ap_req(&header_token);

        // A missing service ticket fails against the unreachable local KDC.
        // Check both the native error and the public wrapper, without ever
        // printing tokens (even a failing assertion must not dump their bytes).
        let missing_target = format!("HTTP/missing.test@{TEST_REALM}");
        let native_error = match initial_token(&missing_target) {
            Ok(_) => panic!("a service ticket absent from the cache must fail"),
            Err(error) => error,
        };
        let error = NegotiateSource::Kerberos {
            target: missing_target,
        }
        .header()
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthenticated);
        assert!(!error.retryable);
        for message in [
            native_error,
            error.message.clone(),
            error.to_string(),
            format!("{error:?}"),
        ] {
            for token in [&token, &header_token] {
                let encoded = base64::engine::general_purpose::STANDARD.encode(token);
                assert!(
                    !message.contains(&encoded),
                    "base64 token leaked in an error"
                );
                assert!(
                    !message.contains(String::from_utf8_lossy(token).as_ref()),
                    "raw token leaked in an error"
                );
            }
        }
    }

    #[test]
    fn cached_service_ticket_creates_sensitive_negotiate_header() {
        if let Err(error) = library() {
            skip_without_gssapi(&error);
            return;
        }
        if std::env::var_os(CACHE_TEST_CHILD).is_some() {
            check_cached_token_and_header();
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("ccache");
        let config = dir.path().join("krb5.conf");
        write_test_cache(&cache);
        std::fs::write(
            &config,
            format!(
                "[libdefaults]\n default_realm = {TEST_REALM}\n dns_lookup_kdc = false\n \
             dns_lookup_realm = false\n rdns = false\n dns_canonicalize_hostname = false\n \
             udp_preference_limit = 1\n[realms]\n {TEST_REALM} = {{\n kdc = 127.0.0.1:1\n }}\n"
            ),
        )
        .unwrap();
        // Only the child sees these environment settings. Other tests in the
        // parent may create GSSAPI contexts concurrently using their own env.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "client::gssapi_runtime::tests::cached_service_ticket_creates_sensitive_negotiate_header", "--nocapture", "--test-threads=1"])
            .env(CACHE_TEST_CHILD, "1")
            .env("KRB5CCNAME", format!("FILE:{}", cache.display()))
            .env("KRB5_CONFIG", &config)
            .output()
            .expect("run the GSSAPI cache test in a child process");
        assert!(
            output.status.success(),
            "child GSSAPI test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("test result: ok. 1 passed;"),
            "the child must run exactly one test, not silently match an empty filter"
        );
    }

    #[test]
    fn oids_match_rfc_1964() {
        // 1.2.840.113554.1.2.2 and 1.2.840.113554.1.2.2.1, DER-encoded.
        assert_eq!(KRB5_MECH.len(), 9);
        assert_eq!(&KRB5_NT_PRINCIPAL_NAME[..9], KRB5_MECH);
        assert_eq!(KRB5_NT_PRINCIPAL_NAME[9], 0x01);
    }
}
