# Contributing to **rustac**

First off, thanks for contributing!
We appreciates you.

## Testing

Building the workspace requires Rust 1.95 or later. The GeoArrow and GeoParquet dependencies require this version.

We aim for comprehensive unit testing of this library.
Please provide tests for any new features, or to demonstrate bugs.
Draft pull requests with a failing test to demonstrate a bug are much appreciated.

To run the tests (for the [default crates](./Cargo.toml#L16)):

```bash
cargo test
```

To run the `rustac` CLI using your local changes:

```bash
cargo run --help
```

### DuckDB

On supported platforms, `cargo build`, `cargo test`, and `cargo run` download a prebuilt [DuckDB 2.0.1](https://github.com/duckdb/duckdb/releases/tag/v2.0.1) shared library on first use.

To use your own copy of DuckDB 2.0.1, set `DUCKDB_LIB_DIR` to the directory containing the shared library.
On Linux, add that directory to `LD_LIBRARY_PATH` so the runtime linker can find `libduckdb.so`.

To build DuckDB from source instead of linking against a system library, use the `duckdb-bundled` feature:

```sh
cargo build -F duckdb-bundled
```

## Linting

We use [prek](https://prek.j178.dev) to run our formatters and linters.
[Install it](https://prek.j178.dev/installation), then:

```sh
prek run --all-files
```

To run `prek` on new commits:

```sh
prek install
```

## Submitting changes

Please open a [pull request](https://docs.github.com/en/pull-requests) with your changes -- make sure to include unit tests.
Please follow standard git commit formatting (subject line 50 characters max, wrap the body at 72 characters).
Run `prek run --all-files` to make sure everything's copacetic.

We use [conventional commits](https://www.conventionalcommits.org/en/v1.0.0/).
Your commits do not have to but if you'd like to format them this way, we would be grateful.

If you can, use `git rebase -i` to create a clean, well-formatted history before opening your pull request.
If you need to make changes after opening your pull request (e.g. to fix CI breakages) we will be grateful if you squash those fixes into their relevant commits.

Thanks so much! \
-Pete Gadomski
