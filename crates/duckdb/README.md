# stac-duckdb

[![GitHub Workflow Status](https://img.shields.io/github/actions/workflow/status/stac-utils/rustac/ci.yml?branch=main&style=for-the-badge)](https://github.com/stac-utils/rustac/actions/workflows/ci.yml)
[![docs.rs](https://img.shields.io/docsrs/stac-duckdb?style=for-the-badge)](https://docs.rs/stac-duckdb/latest/stac_duckdb/)
[![Crates.io](https://img.shields.io/crates/v/stac-duckdb?style=for-the-badge)](https://crates.io/crates/stac-duckdb)
[![Contributor Covenant](https://img.shields.io/badge/Contributor%20Covenant-2.1-4baaaa.svg?style=for-the-badge)](./CODE_OF_CONDUCT)

Use [DuckDB](https://duckdb.org/) to search [stac-geoparquet](https://github.com/stac-utils/stac-geoparquet).

## Usage

```shell
cargo add stac-duckdb
```

See the [documentation](https://docs.rs/stac-duckdb) for more.

## Linking DuckDB

On supported platforms, `libduckdb-sys` downloads a prebuilt [DuckDB 2.0.1](https://github.com/duckdb/duckdb/releases/tag/v2.0.1) shared library on first build.
To use an existing installation instead, set `DUCKDB_LIB_DIR` to the directory containing the shared library.

To compile DuckDB from source and link it statically, enable the `bundled` feature:

```shell
cargo test -p stac-duckdb -F bundled
```

See [the duckdb-rs docs](https://github.com/duckdb/duckdb-rs?tab=readme-ov-file#notes-on-building-duckdb-and-libduckdb-sys) for more.

## Other info

This crate is part of the [rustac](https://github.com/stac-utils/rustac) monorepo, see its README for contributing and license information.
