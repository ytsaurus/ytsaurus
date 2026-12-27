# Native Rust dependency shared through contrib/crates.

CRATE(pyo3_macros_backend)

CRATE_VERSION(0.30.1)

CRATE_EDITION(2024)

CRATE_ROOT(src/lib.rs)

CRATE_MANIFEST(Cargo.toml)

CRATE_SOURCES(
    build.rs
    src/attributes.rs
    src/combine_errors.rs
    src/derive_attributes.rs
    src/frompyobject.rs
    src/intopyobject.rs
    src/introspection.rs
    src/konst.rs
    src/method.rs
    src/module.rs
    src/params.rs
    src/py_expr.rs
    src/pyclass.rs
    src/pyfunction.rs
    src/pyfunction/signature.rs
    src/pyimpl.rs
    src/pymethod.rs
    src/quotes.rs
    src/utils.rs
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

PEERDIR(
    contrib/crates/heck-0.5.0
    contrib/crates/proc-macro2-1.0.107
    contrib/crates/quote-1.0.47
    contrib/crates/syn-3.0.9
)

CRATE_BUILD_SCRIPT(contrib/crates/pyo3-macros-backend-0.30.1/build_script)

CRATE_ENV(PYO3_CONFIG_FILE=${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

CRATE_INPUTS(${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

LICENSE(
    Apache-2.0 AND
    MIT
)

LICENSE_TEXTS(.yandex_meta/licenses.list.txt)

VERSION(0.30.1)

ORIGINAL_SOURCE(https://static.crates.io/crates/pyo3-macros-backend/pyo3-macros-backend-0.30.1.crate)

CRATE_FEATURES(
    experimental-inspect
)

END()

RECURSE(
    build_script
)
