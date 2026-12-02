# Oxigraph Android feasibility: results (2026-12-02)

Oxigraph 0.5.13, UniFFI 0.29, Rust 1.100.1, NDK 28.2 (r28c), target aarch64-linux-android (API 30).

## Licenses
* `oxigraph` 0.5.13: `MIT OR Apache-2.0` (Cargo.toml; LICENSE-MIT and LICENSE-APACHE in the GitHub repo, not in the crate tarball).
* All oxigraph family crates (oxrdf, oxrdfio, oxttl, oxrdfxml, oxjsonld, oxsdatatypes, oxiri, spargebra, sparopt,
  spareval, sparesults): `MIT OR Apache-2.0`. `oxilangtag`: MIT.
* `oxrocksdb-sys` 0.5.13 (only with `rocksdb`): `GPL-2.0-only OR Apache-2.0`. It vendors RocksDB, which is
  dual GPL-2.0 / Apache-2.0 (choose Apache-2.0; `rocksdb/LICENSE.Apache`), and LevelDB-derived code (BSD-3,
  `rocksdb/LICENSE.leveldb`), plus lz4 (library BSD-2-Clause, lz4/lib/LICENSE). Build-only: bindgen, cc, pkg-config.
* UniFFI crates: MPL-2.0 (already used by vault-search-ffi). Rest of the tree: MIT / Apache-2.0 / Unlicense.

## Builds (aarch64-linux-android, release, stripped with llvm-strip --strip-unneeded)
| variant | builds | .so | gzip -9 | in debug APK (deflate) |
|---|---|---|---|---|
| in-memory (default features) | yes, 1m12s, no warnings, no C++ toolchain | 4.83 MB | 1.96 MB | +2.11 MB |
| in-memory, opt-level=s + fat LTO + cgu=1 | yes, 1m37s | 3.77 MB | 1.53 MB | n/a (not put in an APK) |
| rocksdb, default (shared libc++) | yes, 3m02s | 11.28 MB (+ needs libc++_shared.so) | 4.57 MB | n/a |
| rocksdb, `CXXSTDLIB=c++_static` | yes, 3m02s | 11.52 MB | 4.66 MB | +5.00 MB |

Baseline APK (VaultHome 6283668): 54.37 MB of entries. With JNA aar + generated bindings but no native lib: +0.43 MB.
With the rocksdb-static lib: 59.81 MB (+5.44 MB total). With the in-memory lib: 56.91 MB (+2.54 MB total).
RocksDB builds needed: a libclang for bindgen (`LIBCLANG_PATH`); cargo-ndk supplies the bindgen sysroot flags.
No source changes to oxigraph or oxrocksdb-sys were needed.

## Host (x86_64, release), 13 ontology files
See `host-mem.txt`/`host-rocks.txt` content below; 2,038 triples from 13 files; no dated literals in the ontology,
so 20,000 synthetic `vault:at` xsd:dateTime events (60,000 triples) were added.

in-memory: load 5.4 ms; synthetic 103 ms. Median query ms: classes+labels 0.10, devices join/aggregate 0.07,
subclass closure `rdfs:subClassOf+` 0.08, label CONTAINS 5.3 (scan of 62k triples), dateTime range COUNT 3.8,
dateTime ORDER BY DESC LIMIT 5 13.3, definitionOf 0.03-0.08, usages 0.08.
rocksdb (on-disk): load 111 ms; synthetic 345 ms. classes 1.4, join 0.9, closure 1.5, CONTAINS 7.1, dateTime range 4.9,
ORDER BY DESC LIMIT 5 89, definitionOf 0.16-0.53, usages 0.4-1.0.
(Host RocksDB build used zig c++ as the C++ compiler because the box has no g++.)
