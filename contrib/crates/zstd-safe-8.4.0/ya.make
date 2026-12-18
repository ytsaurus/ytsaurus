# Native Rust build with dependencies shared through contrib/crates.

CRATE(zstd_safe)

CRATE_VERSION(8.4.0)
CRATE_EDITION(2018)
CRATE_ROOT(src/lib.rs)
CRATE_MANIFEST(Cargo.toml)

CRATE_SOURCES(
    build.rs
    src/constants.rs
    src/constants_experimental.rs
    src/constants_seekable.rs
    src/rust_allocator.rs
    src/seekable.rs
    src/tests.rs
    tests/support/rust_allocator.rs
    tests/with_rust_allocator.rs
    tests/with_rust_allocator_dictionaries.rs
    tests/with_rust_allocator_one_shot.rs
)

CRATE_INPUTS(
    Cargo.lock
    LICENSE
    Readme.md
)

CRATE_FLAGS(--cap-lints=allow)

CRATE_FEATURES(
    alloc
    std
)

PEERDIR(
    contrib/crates/zstd-sys-2.2.0+zstd.1.6.0
)

CRATE_BUILD_SCRIPT(contrib/crates/zstd-safe-8.4.0/build_script)

LICENSE("BSD-3-Clause")
VERSION(8.4.0)
ORIGINAL_SOURCE(https://static.crates.io/crates/zstd-safe/zstd-safe-8.4.0.crate)

CRATE_FEATURES(
    arrays
    experimental
    legacy
    zdict_builder
    zstdmt
)

END()

RECURSE(build_script)
