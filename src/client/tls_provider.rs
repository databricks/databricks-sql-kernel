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

use std::sync::Once;

use rustls::NamedGroup;

use crate::klog::{debug, warn};

const DISABLE_PQC: &str = "DATABRICKS_KERNEL_DISABLE_PQC";

/// Installs aws-lc-rs as the process-wide rustls provider unless the host application
/// installed one first. reqwest reads the process default when it builds a client, so
/// this runs before every `Client::builder().build()`. `DATABRICKS_KERNEL_DISABLE_PQC`,
/// read once, limits the offer to the classical groups.
pub(crate) fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let disable_pqc = pqc_disabled(std::env::var(DISABLE_PQC).ok().as_deref());
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        if disable_pqc {
            provider.kx_groups.retain(|group| {
                matches!(
                    group.name(),
                    NamedGroup::X25519 | NamedGroup::secp256r1 | NamedGroup::secp384r1
                )
            });
            debug!("post-quantum key exchange disabled by DATABRICKS_KERNEL_DISABLE_PQC");
        }
        if provider.install_default().is_err() {
            if disable_pqc {
                warn!("DATABRICKS_KERNEL_DISABLE_PQC has no effect: the host application installed its own rustls crypto provider");
            } else {
                debug!("rustls crypto provider already installed by the host application");
            }
        }
    });
}

fn pqc_disabled(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        let value = value.trim();
        value == "1" || value.eq_ignore_ascii_case("true")
    })
}

#[cfg(test)]
mod tests {
    use super::pqc_disabled;

    #[test]
    fn disable_pqc_is_set_only_by_one_or_true() {
        for value in ["1", "true", "TRUE", " True "] {
            assert!(pqc_disabled(Some(value)), "{value:?}");
        }
        for value in [None, Some(""), Some("0"), Some("false"), Some("yes")] {
            assert!(!pqc_disabled(value), "{value:?}");
        }
    }
}
