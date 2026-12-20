<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Functions on their way to datafusion-spark

These functions are in pull requests to datafusion-spark. They are here until those are merged and
released. Fixes belong there first.

| Function | Pull request | Commit | Files |
|---|---|---|---|
| `sort_array` | [#522] | `aaa36ec` | `array/sort_array.rs` |
| `get_json_object` | [#523] | `28a7a30` | `json/get_json_object.rs`, `json/jackson.rs` |
| `filter` | [#524] | `a7ce254` | `lambda/filter.rs` |

The paths are those of `crates/spark/src/function` in datafusion-spark, and the files are the same. The
other files there are helpers that datafusion-spark does not export, copied at `aaa36ec` without their
tests. `lib.rs` and the `mod.rs` files are this project's.

## Taking a newer version

Copy the files again, update the commits here, and run `cargo test --workspace --all-features`, then the
coverage suite, as [CLAUDE.md] says.

## Removing a function

When a release of datafusion-spark has the function, delete its files and its entry in `lib.rs`. Delete the
crate with the last one.

[#522]: https://github.com/apache/datafusion-spark/pull/522
[#523]: https://github.com/apache/datafusion-spark/pull/523
[#524]: https://github.com/apache/datafusion-spark/pull/524
[CLAUDE.md]: ../../CLAUDE.md
