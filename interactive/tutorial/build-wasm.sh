#!/bin/sh
# Compile DDIR to WebAssembly, and put it beside the page as `page/ddir.wasm`.
set -e
cd "$(dirname "$0")"
target=$(cargo metadata --format-version 1 --no-deps | sed 's/.*"target_directory":"\([^"]*\)".*/\1/')
cargo build --profile wasm --target wasm32-unknown-unknown -p ddir-tutorial
cp "$target/wasm32-unknown-unknown/wasm/ddir_tutorial.wasm" page/ddir.wasm
