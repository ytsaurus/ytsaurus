# Built from the exact sources and features in pyroscope-io/rust/Cargo.lock.

RUST_BUILD_SCRIPT(build_script_build)

WITHOUT_LICENSE_TEXTS()

CRATE_VERSION(0.30.1)

CRATE_EDITION(2024)

CRATE_ROOT(../build.rs)

CRATE_MANIFEST(../Cargo.toml)

CRATE_MANIFEST_DIR(..)

CRATE_SOURCES(
    ../src/attributes.rs
    ../src/combine_errors.rs
    ../src/derive_attributes.rs
    ../src/frompyobject.rs
    ../src/intopyobject.rs
    ../src/introspection.rs
    ../src/konst.rs
    ../src/lib.rs
    ../src/method.rs
    ../src/module.rs
    ../src/params.rs
    ../src/py_expr.rs
    ../src/pyclass.rs
    ../src/pyfunction.rs
    ../src/pyfunction/signature.rs
    ../src/pyimpl.rs
    ../src/pymethod.rs
    ../src/quotes.rs
    ../src/utils.rs
)

CRATE_INPUTS(
    ../.cargo_vcs_info.json
    ../Cargo.lock
    ../Cargo.toml
    ../Cargo.toml.orig
    ../LICENSE-APACHE
    ../LICENSE-MIT
)

CRATE_FLAGS(--cap-lints=allow)

CRATE_ENV(PYO3_CONFIG_FILE=${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

CRATE_INPUTS(${ARCADIA_ROOT}/contrib/crates/pyo3-build-config-0.30.1/python-config.txt)

LICENSE("MIT OR Apache-2.0")

VERSION(0.30.1)

ORIGINAL_SOURCE(https://static.crates.io/crates/pyo3-macros-backend/pyo3-macros-backend-0.30.1.crate)

END()
