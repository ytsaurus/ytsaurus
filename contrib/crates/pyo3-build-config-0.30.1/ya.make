# Native Rust dependency shared through contrib/crates.

CRATE(pyo3_build_config)

CRATE_VERSION(0.30.1)

CRATE_EDITION(2024)

CRATE_ROOT(src/lib.rs)

CRATE_MANIFEST(Cargo.toml)

CRATE_SOURCES(
    src/errors.rs
    src/impl_.rs
)

CRATE_INPUTS(
    .cargo_vcs_info.json
    Cargo.lock
    Cargo.toml
    Cargo.toml.orig
    LICENSE-APACHE
    LICENSE-MIT
)

CRATE_FLAGS(--cap-lints=allow)

CRATE_FEATURES(
    default
    extension-module
)

PEERDIR(
    contrib/crates/target-lexicon-0.13.5
)

CRATE_ENV(PYO3_CONFIG_FILE=${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

CRATE_INPUTS(${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

LICENSE(
    Apache-2.0 AND
    MIT
)

LICENSE_TEXTS(.yandex_meta/licenses.list.txt)

VERSION(0.30.1)

ORIGINAL_SOURCE(https://static.crates.io/crates/pyo3-build-config/pyo3-build-config-0.30.1.crate)

END()
