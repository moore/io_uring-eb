//! Build only the userspace ring adapter. The BPF programs are loaded as
//! separate ELF objects so trials can compare them in one boot.
use std::path::Path;

fn main() {
    let lab = Path::new("../..");
    let cache = lab.join("../../target/bpf-lab");
    let tools = cache.join("tools/usr");
    let libs = tools.join("lib/x86_64-linux-gnu");
    let out = cache.join("out");
    for f in ["bpf.c", "../../ring.h", "../../attach.h", "../../shared.h"] {
        println!("cargo:rerun-if-changed={f}");
    }
    cc::Build::new()
        .file("bpf.c")
        .include(lab)
        .include(out.join("include"))
        .include(tools.join("include"))
        .include(tools.join("include/x86_64-linux-gnu"))
        .flag("-isystem")
        .flag(out.join("guest/usr/include").as_os_str())
        .define("UKV_SEARCH", None)
        .define("UKV_BENCH", None)
        .define("UKV_GROUP", None)
        .warnings_into_errors(true)
        .compile("search");
    for path in [libs, out.join("libbpf")] {
        println!(
            "cargo:rustc-link-search=native={}",
            path.canonicalize().unwrap().display()
        );
    }
    for lib in ["bpf", "elf", "zstd"] {
        println!("cargo:rustc-link-lib=static={lib}");
    }
}
