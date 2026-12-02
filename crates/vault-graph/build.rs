//! On Android, oxrocksdb-sys produces a static archive with unresolved C++ ABI
//! symbols. rustc's cdylib link does not pull in libc++ unless we ask, so an
//! earlier libvault_graph.so shipped with undefined `__cxa_throw` / `operator new`
//! and no DT_NEEDED for libc++ — which makes dlopen fail on device.
//!
//! Link the NDK's shared libc++ and ship `libc++_shared.so` next to the cdylib.
//! Do not use `rustc-link-lib=static=...`: that emits `-Bstatic`, which also
//! statically links libc.a into the .so (no DT_NEEDED, a second copy of libc).
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_ROCKSDB");
    if std::env::var("CARGO_CFG_TARGET_OS").ok().as_deref() != Some("android") {
        return;
    }
    if std::env::var("CARGO_FEATURE_ROCKSDB").is_err() {
        return;
    }
    println!("cargo:rustc-link-arg-cdylib=-lc++");
}
