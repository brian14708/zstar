# Zstar CLI

The `zstar` binary is a placeholder. It prints a status message and exits
with code 1.

To list an archive or stream one file, run the [Rust SDK example](../zstar/examples/local_file.rs)
from the repository root on Unix or Windows.

```sh
cargo run --quiet -p zstar --example local_file -- example.tar.zst
cargo run --quiet -p zstar --example local_file -- example.tar.zst docs/readme.txt
```
