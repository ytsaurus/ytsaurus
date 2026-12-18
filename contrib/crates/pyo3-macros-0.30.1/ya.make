# Native Rust dependency shared through contrib/crates.

CRATE_PROC_MACRO(pyo3_macros)

CRATE_VERSION(0.30.1)

CRATE_EDITION(2024)

CRATE_ROOT(src/lib.rs)

CRATE_MANIFEST(Cargo.toml)

CRATE_INPUTS(
    .cargo_vcs_info.json
    Cargo.lock
    Cargo.toml
    Cargo.toml.orig
    LICENSE-APACHE
    LICENSE-MIT
)

CRATE_FLAGS(--cap-lints=allow)

PEERDIR(
    contrib/crates/proc-macro2-1.0.107
    contrib/crates/pyo3-macros-backend-0.30.1
    contrib/crates/quote-1.0.47
    contrib/crates/syn-3.0.9
)

CRATE_ENV(PYO3_CONFIG_FILE=${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

CRATE_INPUTS(${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

LICENSE(
    Apache-2.0 AND
    MIT
)

LICENSE_TEXTS(.yandex_meta/licenses.list.txt)

VERSION(0.30.1)

ORIGINAL_SOURCE(https://static.crates.io/crates/pyo3-macros/pyo3-macros-0.30.1.crate)

CRATE_FEATURES(
    experimental-inspect
)

END()
