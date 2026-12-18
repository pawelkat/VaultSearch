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
  `turtleSubjectChunks` (optional per-subject Turtle chunks; not used by the embedding index),
  `resolveLinks()` / `linkMismatches()` (Step 1a, below).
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

## Step 1a: stable ids and link resolution

Follows the vault rule "stable id next to every ontology link" (decided 2026-12-16 / 2026-12-18).

**Ids.** `vid:x`, `vault:X` and `tag:x` are CURIEs expanded with the fixed prefix map
`vid:` = `https://pawelkat.github.io/vault-ontology/id/`, `vault:` = `https://pawelkat.github.io/vault-ontology/ns#`,
`tag:` = `https://pawelkat.github.io/vault-ontology/tag/`. Full `https://`, `http://` and `urn:` IRIs pass
through unchanged. Any other `prefix:` is `unknown-prefix`; a bare word, empty local part, whitespace or
IRI-forbidden characters is `malformed-id`. Inline ` # comment`s and quotes are stripped.

**Mapping at `load_note` time** (in the note's own file graph):

| Frontmatter | Triples |
|---|---|
| `iri: https://.../id/towerx` (or a CURIE) | `<urn:vault:note:PATH> vault:stableId <https://.../id/towerx>` |
| `host: "[[TowerX]]"` | `<note> vault:host <urn:vault:link:TowerX>` (path links: `urn:vault:note:<path>`), plus a record `urn:vault:fmlink:<path>/host/0` (`fmLinkSource`, `fmLinkKey`, `fmLinkIndex`, `fmLinkTarget`) |
| `projects: ["[[A]]", "[[B]]"]` | one `vault:projects` triple and one `fmlink` record per position |
| `host_id: vid:towerx`, `projects_ids: [...]` | record `urn:vault:idref:<path>/<key>/<index or ->` with `idRefSource` (the note), `idRefKey`, `idRefRaw`, `idRefIndex`, `idRefList`, and `idRefId` (expanded) or `idRefError` |
| `release_id: vid:...` without `release:` | ID-only reference: `<note> vault:release <id>` and `<note> vault:linksTo <id>` |
| length difference between `<key>` and `<key>_ids` | `idRefLengthIssue` on `urn:vault:idref:<path>/<key>/len` |
| `aliases:` | `<note> vault:alias "..."` (used to resolve bare links) |

The built-in keys `type`, `status`, `date`, `created`, `tags`, `title`, `about`, `project` keep their
existing mapping and are not treated as link relations. Bad ids never fail `load_note`.

**Resolution.** `resolve_links()` rebuilds the named graph `urn:vault:graph/resolved`
(`RESOLVED_GRAPH`) from scratch, so load order does not matter and `load_note` stays local to one file:

* A bare body wikilink (`urn:vault:link:TowerX`) or path link (`urn:vault:note:<path>`) is matched to a
  loaded note by path, then by file name, title or alias (case-insensitive). It adds
  `<note> vault:linksTo <target note>` and `<note> vault:linksTo <stable id>`, where the stable id is the
  target's `iri:` or an instance that names the target by path (`vid:x vault:vaultNote "path"`).
  The link node itself gets `vault:resolvesTo`.
* Frontmatter relations `vault:<key>` gain the resolved target note and its stable id, plus the id
  written beside the link. If the link no longer resolves (renamed or moved), the id is the fallback.
  The derived targets are also added as `vault:linksTo`.
* A bare name that matches several notes is not guessed; it is reported as `ambiguous-link`.

**Mismatches.** `resolve_links()` returns a `ResolveReport` (`triples`, `resolved_links`,
`unresolved_links`, `mismatches`, `elapsed_ms`); `link_mismatches()` returns the last list. Each
`LinkMismatch` has `path`, `key`, `kind` and `detail`. Kinds: `link-id-mismatch` (the wikilink resolves
to a note whose stable id differs from the paired `_id` / `_ids` entry), `list-length-mismatch`,
`unknown-prefix`, `malformed-id`, `ambiguous-link`, `duplicate-iri` (two notes with the same `iri:`).

**Snapshots.** The resolved graph is part of the N-Quads snapshot; `restore()` runs `resolve_links()`
again, so mismatches are available after a restore.

**`chip_sparql`.** The chip query now matches over the union of all asserted graphs (the default graph)
instead of one `GRAPH ?g`, because a resolved `vault:linksTo <vid:...>` lives in the resolved graph while
the note's `vault:title` lives in the note's file graph, and `skos:exactMatch` lives in the tags file.

**vault-searchd** calls `resolve_links()` at the end of every graph sync, saves the snapshot afterwards,
and logs `resolved=<triples>` and any link/id mismatches.
