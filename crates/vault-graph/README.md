# vault-graph (spike)

Feasibility spike: an embedded [Oxigraph](https://github.com/oxigraph/oxigraph) 0.5.13 SPARQL 1.1 store over the
vault's `Ontology/*.ttl`, callable from Kotlin through UniFFI. Not wired into vault-searchd yet.

* One named graph per Turtle file (`urn:vault:file:<name>`), so every triple keeps its source file.
  Queries see all graphs as the default graph.
* API: `VaultGraph.newInMemory()`, `openOnDisk(path)` (needs `--features rocksdb`), `loadDir`, `loadTurtle`,
  `loadFile`, `loadNote` (markdown frontmatter, wikilinks, tags, folder class, typed dates),
  `removeFile`, `snapshot` / `restore` (N-Quads plus a path/sha256 manifest),
  `query(sparql)`, `queryLimited`, `definitionOf(iri)`, `usages(iri)`, `tripleCount()`,
  `replaceTagSuggestions` (written only to `urn:vault:graph/suggested`, hidden from the default graph),
  `synthesizeEvents(n)`, `processRssKb()`; free functions `graphBenchQueries()`, `graphBenchIris()`,
  `graphHasRocksdb()`, `compileJsonQuery`, `chipSparql`, `noteSchemaCard`, `lexicalShortIds`,
  `turtleSubjectChunks` (optional per-subject Turtle chunks; not used by the embedding index).
* `Ontology/tags.ttl` stays in the vault (personal). The SHACL shape is `shapes/tags.shacl.ttl`.
* Features: default = in-memory only (pure Rust, no C++ toolchain). `rocksdb` = also the on-disk store
  (builds RocksDB from C++ via `oxrocksdb-sys`; needs a libclang for bindgen).

## Build

```sh
# Android arm64, in-memory only
cargo ndk -t arm64-v8a -P 30 -o out/jniLibs build --release -p vault-graph
# Android arm64, RocksDB-capable (links shared libc++; also package libc++_shared.so)
export LIBCLANG_PATH=<dir containing libclang.so>
cargo ndk -t arm64-v8a -P 30 -o out/jniLibs build --release -p vault-graph --features rocksdb
# build.rs adds -lc++; copy the NDK's libc++_shared.so into the same jniLibs/arm64-v8a folder
# Kotlin bindings from the built library
cargo run -p vault-graph --bin uniffi-bindgen -- generate --library <libvault_graph.so> --language kotlin \
  --out-dir out/kt --config crates/vault-graph/uniffi.toml
```

Host benchmark: `cargo run --release -p vault-graph --example bench -- <Ontology dir> [synthetic events]`.

## Lockfile note

`spareval` 0.2.9 accepts `md-5`/`sha1` `>=0.10, <0.12` but `sha2` resolves to 0.10 (via `oxrdf`), so a fresh
resolve can mix `digest` 0.10 and 0.11 and fail to compile (`Sha256: Digest` not satisfied). Cargo.lock pins
`md-5` and `sha1` to 0.10.6 to keep one `digest`. The `sha256_and_md5_functions_link` test guards this.

## Android link

The RocksDB cdylib must be linked with the NDK's **shared** `libc++` (`-lc++`, added by `build.rs`) and `libc++_shared.so` must be packaged next to `libvault_graph.so`. rustc does not add that dependency on its own. Do not use `rustc-link-lib=static=c++_static`: Cargo emits `-Bstatic`, which also statically links `libc.a` into the .so and drops `DT_NEEDED libc.so`. The in-memory-only build has no C++ and does not need this.
