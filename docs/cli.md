---
description: The rustac command-line interface (CLI)
---

# Command-line interface (CLI)

With Rust 1.95 or later, install **rustac** with Cargo:

```sh
cargo install rustac
```

On supported platforms, the build downloads a prebuilt DuckDB 2.0.1 shared library.
The installed CLI still needs to find that library at runtime.
On Linux, add the directory containing `libduckdb.so` to `LD_LIBRARY_PATH` if it isn't on the system library path.

To use an existing DuckDB 2.0.1 installation instead of downloading it, point `DUCKDB_LIB_DIR` at the library directory:

```sh
DUCKDB_LIB_DIR=/path/to/lib cargo install rustac
```

To compile DuckDB from source and link it statically, use `duckdb-bundled`:

```sh
cargo install rustac -F duckdb-bundled
```

You can also install the Python wheel, which includes **libduckdb**:

```shell
python -m pip install rustac
```

Check the installation with:

```shell
rustac --help
```

To get shell completions, use:

```shell
rustac generate-completions <your-shell> > <completion-file>
```

## History

The CLI was announced at [@gadomski's](https://github.com/gadomski/) [2024 FOSS4G-NA presentation](https://www.gadom.ski/2024-09-FOSS4G-NA-rustac/).
