//! Linker options of the shared library.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let var = |name| std::env::var(name).unwrap_or_default();
    let os = var("CARGO_CFG_TARGET_OS");
    if os != "linux" && os != "android" {
        return;
    }
    // The engine's threads and thread-locals outlive a stop, so `dlclose` must not unmap it.
    println!("cargo:rustc-cdylib-link-arg=-Wl,-z,nodelete");
    println!("cargo:rustc-cdylib-link-arg=-Wl,-soname,liboutpace_engine.so");
    // 64-bit Android devices may use 16 KiB pages; NDKs before r28 still align to 4 KiB.
    if os == "android" && var("CARGO_CFG_TARGET_POINTER_WIDTH") == "64" {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-z,max-page-size=16384");
    }
}
