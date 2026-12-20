<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Functions

The built-in functions of Spark 4.1 and their aliases, checked with the examples in Spark's
documentation. [Spark coverage](README.md) says what the statuses mean.

Functions are resolved by name. The ones in this project's `src/functions.rs`, `src/datetime.rs` and
[`crates/functions`](../../crates/functions/VENDORED.md) come first, then those of datafusion-spark, then
DataFusion's when it has a function of that name. DataFusion's other names for a function that
datafusion-spark implements are not available, such as `array_has` and `list_has` for `array_contains`,
or `datetrunc` for `date_trunc`.

The lambda function of `filter` can be evaluated for elements that Spark skips. In ANSI mode,
`filter(a, x -> x != 0 AND 100 / x > 1)` gives a division by zero error if `a` has a 0.

`rand` and `randn` with a seed repeat their values on every run, but not Spark's values.

`date_format` and `from_unixtime` take Spark's datetime patterns, except for `g`, full names of time zones
other than UTC (`zzzz`), and short names of zones that have none in the time zone database. These are errors.
So are the patterns that Spark accepts only with `spark.sql.legacy.timeParserPolicy` set to `LEGACY`.

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

| Group | Same as Spark | Partly | Different type | Different result | Fails | Missing | Total |
|---|---|---|---|---|---|---|---|
| [Aggregate](#aggregate) | 30 | 8 | 3 |  | 10 | 25 | 76 |
| [Array](#array) | 19 | 1 | 1 |  | 1 | 3 | 25 |
| [Bitwise](#bitwise) | 13 |  |  |  |  |  | 13 |
| [CSV](#csv) |  |  |  |  |  | 3 | 3 |
| [Collection](#collection) | 3 | 2 | 1 |  |  |  | 6 |
| [Conditional](#conditional) | 9 |  |  |  |  | 2 | 11 |
| [Conversion](#conversion) | 13 |  |  |  | 1 |  | 14 |
| [Date and time](#date-and-time) | 18 | 5 | 6 |  | 16 | 30 | 75 |
| [Generator](#generator) |  | 6 |  |  | 1 | 2 | 9 |
| [Hash](#hash) | 7 |  |  |  |  |  | 7 |
| [JSON](#json) | 2 | 1 |  | 1 |  | 3 | 7 |
| [Lambda](#lambda) | 1 |  |  |  | 1 | 10 | 12 |
| [Map](#map) | 7 |  |  |  |  | 2 | 9 |
| [Math](#math) | 49 | 8 | 1 |  | 1 | 9 | 68 |
| [Other](#other) | 6 |  |  |  | 9 | 32 | 47 |
| [Predicate](#predicate) | 15 | 2 |  |  |  | 4 | 21 |
| [String](#string) | 40 | 13 | 2 | 1 | 2 | 15 | 73 |
| [Struct](#struct) | 2 |  |  |  |  |  | 2 |
| [Table](#table) | 1 |  |  |  |  |  | 1 |
| [URL](#url) | 5 |  |  |  |  |  | 5 |
| [Variant](#variant) |  |  |  |  | 3 | 7 | 10 |
| [Window](#window) | 4 |  | 2 |  | 3 |  | 9 |
| [XML](#xml) |  |  |  |  |  | 12 | 12 |
| **All** | 244 | 46 | 16 | 2 | 48 | 159 | 515 |

## Aggregate

Same as Spark: `array_agg`, `avg`, `bit_and`, `bit_or`, `bit_xor`, `bool_and`, `bool_or`, `collect_list`, `collect_set`, `corr`, `count`, `covar_pop`, `covar_samp`, `max`, `mean`, `min`, `regr_avgx`, `regr_avgy`, `regr_intercept`, `regr_r2`, `regr_slope`, `regr_sxx`, `regr_sxy`, `regr_syy`, `stddev`, `stddev_pop`, `stddev_samp`, `try_sum`, `var_pop`, `var_samp`

Missing: `any`, `approx_percentile`, `approx_top_k`, `bitmap_and_agg`, `bitmap_construct_agg`, `bitmap_or_agg`, `count_if`, `count_min_sketch`, `every`, `first`, `grouping_id`, `histogram_numeric`, `kurtosis`, `last`, `max_by`, `min_by`, `mode`, `percentile`, `percentile_approx`, `percentile_disc`, `skewness`, `some`, `std`, `try_avg`, `variance`

| Function | Status | Details |
|---|---|---|
| `any_value` | Partly | 1 of 3 examples. Different result: `5`, Spark gives `NULL` |
| `approx_count_distinct` | Different type | `decimal(20,0)`, Spark gives `bigint` |
| `approx_top_k_accumulate` | Fails | no function `approx_top_k_estimate` |
| `approx_top_k_combine` | Fails | no function `approx_top_k_accumulate` |
| `first_value` | Partly | 2 of 3 examples. Fails: Error during planning: The function 'first\_value' expected 1 arguments but received 2. |
| `grouping` | Different type | `int`, Spark gives `tinyint` |
| `hll_sketch_agg` | Fails | no function `hll_sketch_estimate` |
| `hll_union_agg` | Fails | no function `hll_sketch_agg` |
| `kll_sketch_agg_bigint` | Fails | no function `kll_sketch_to_string_bigint` |
| `kll_sketch_agg_double` | Fails | no function `kll_sketch_to_string_double` |
| `kll_sketch_agg_float` | Fails | no function `kll_sketch_to_string_float` |
| `last_value` | Partly | 2 of 3 examples. Fails: Error during planning: The function 'last\_value' expected 1 arguments but received 2. |
| `listagg` | Partly | 1 of 7 examples. Fails: Error during planning: Failed to coerce arguments to satisfy a call to 'string\_agg' function: coercion from Utf8 ... |
| `median` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'median' failed to match any signature, errors: Error during planning: Function '... |
| `percentile_cont` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'percentile\_cont' failed to match any signature, errors: Error during planning: F... |
| `regr_count` | Different type | `decimal(20,0)`, Spark gives `bigint` |
| `string_agg` | Partly | 1 of 7 examples. Fails: Error during planning: Failed to coerce arguments to satisfy a call to 'string\_agg' function: coercion from Utf8 ... |
| `sum` | Partly | 2 of 3 examples. Fails: Execution error: [return\_type] SUM not supported for Null |
| `theta_intersection_agg` | Fails | no function `theta_sketch_agg` |
| `theta_sketch_agg` | Fails | no function `theta_sketch_estimate` |
| `theta_union_agg` | Fails | no function `theta_sketch_agg` |

## Array

Same as Spark: `array`, `array_compact`, `array_contains`, `array_distinct`, `array_except`, `array_insert`, `array_intersect`, `array_join`, `array_max`, `array_min`, `array_position`, `array_remove`, `array_repeat`, `array_union`, `arrays_overlap`, `flatten`, `shuffle`, `slice`, `sort_array`

Missing: `array_size`, `get`, `sequence`

| Function | Status | Details |
|---|---|---|
| `array_append` | Partly | 2 of 3 examples. Different result: `2`, Spark gives `NULL` |
| `array_prepend` | Fails | array\_prepend does not support type Utf8. |
| `arrays_zip` | Different type | `array<struct<1:int,2:int>>`, Spark gives `array<struct<0:int,1:int>>` |

## Bitwise

Same as Spark: `&`, `<<`, `>>`, `>>>`, `^`, `bit_count`, `bit_get`, `getbit`, `shiftleft`, `shiftright`, `shiftrightunsigned`, `` | ``, `~`


## CSV

Missing: `from_csv`, `schema_of_csv`, `to_csv`


## Collection

Same as Spark: `element_at`, `size`, `try_element_at`

| Function | Status | Details |
|---|---|---|
| `cardinality` | Different type | `decimal(20,0)`, Spark gives `int` |
| `concat` | Partly | 1 of 2 examples. Different result: `[1, 2, 3][4, 5][6]`, Spark gives `[1, 2, 3, 4, 5, 6]` |
| `reverse` | Partly | 1 of 2 examples. Different result: `]3 ,4 ,1 ,2[`, Spark gives `[3, 4, 1, 2]` |

## Conditional

Same as Spark: `between`, `coalesce`, `if`, `ifnull`, `nanvl`, `nullif`, `nvl`, `nvl2`, `when`

Missing: `nullifzero`, `zeroifnull`


## Conversion

Same as Spark: `bigint`, `binary`, `boolean`, `cast`, `date`, `decimal`, `double`, `float`, `int`, `smallint`, `string`, `timestamp`, `tinyint`

| Function | Status | Details |
|---|---|---|
| `time` | Fails | Arrow type Time64(µs) has no Spark type |

## Date and time

Same as Spark: `current_date`, `date_diff`, `date_format`, `date_from_unix_date`, `datediff`, `dayname`, `dayofweek`, `from_unixtime`, `make_date`, `make_dt_interval`, `monthname`, `next_day`, `timestamp_micros`, `trunc`, `unix_date`, `unix_micros`, `unix_millis`, `unix_seconds`

Missing: `convert_timezone`, `curdate`, `current_timezone`, `day`, `dayofmonth`, `dayofyear`, `localtimestamp`, `make_timestamp`, `make_timestamp_ltz`, `make_timestamp_ntz`, `make_ym_interval`, `month`, `months_between`, `quarter`, `time_diff`, `timestamp_millis`, `timestamp_seconds`, `to_timestamp_ltz`, `to_timestamp_ntz`, `to_unix_timestamp`, `try_make_interval`, `try_make_timestamp`, `try_make_timestamp_ltz`, `try_make_timestamp_ntz`, `try_to_date`, `try_to_time`, `try_to_timestamp`, `unix_timestamp`, `weekofyear`, `year`

| Function | Status | Details |
|---|---|---|
| `add_months` | Fails | Failed to coerce arguments to satisfy a call to 'add\_months' function: coercion from Utf8, Int32 to the signature Exact(Date32, Int32) fa... |
| `current_time` | Fails | Arrow type Time64(ns) has no Spark type |
| `current_timestamp` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `date_add` | Fails | Failed to coerce arguments to satisfy a call to 'date\_add' function: coercion from Utf8, Int32 to the signature OneOf(Exact(Date32, Int8)... |
| `date_part` | Partly | 3 of 8 examples. Different result: `1`, Spark gives `1.000001` |
| `date_sub` | Fails | Failed to coerce arguments to satisfy a call to 'date\_sub' function: coercion from Utf8, Int32 to the signature OneOf(Exact(Date32, Int8)... |
| `date_trunc` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `dateadd` | Fails | Failed to coerce arguments to satisfy a call to 'date\_add' function: coercion from Utf8, Int32 to the signature OneOf(Exact(Date32, Int8)... |
| `datepart` | Partly | 3 of 8 examples. Different result: `1`, Spark gives `1.000001` |
| `extract` | Partly | 3 of 11 examples. Different result: `1`, Spark gives `1.000001` |
| `from_utc_timestamp` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `hour` | Fails | Function 'hour' requires Timestamp, but received String (DataType: Utf8).. |
| `last_day` | Fails | Failed to coerce arguments to satisfy a call to 'last\_day' function: coercion from Utf8 to the signature Exact(Date32) failed. |
| `make_interval` | Partly | 1 of 3 examples. Different result: '1211 mons 8 days 12 hours 30 mins 1.001001000 secs', Spark gives '100 years 11 months 8 days 12 hours... |
| `make_time` | Fails | Arrow type Time64(ns) has no Spark type |
| `minute` | Fails | Function 'minute' requires Timestamp, but received String (DataType: Utf8).. |
| `now` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `second` | Fails | Function 'second' requires Timestamp, but received String (DataType: Utf8).. |
| `session_window` | Fails | Cannot resolve column `session_window.start`. Available columns: tab.a, tab.b |
| `time_trunc` | Fails | Arrow type Time64(µs) has no Spark type |
| `to_date` | Partly | 1 of 2 examples. Fails: Execution error: Error parsing timestamp from '2016-12-31' using format 'yyyy-MM-dd': input contains invalid char... |
| `to_time` | Fails | Arrow type Time64(ns) has no Spark type |
| `to_timestamp` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `to_utc_timestamp` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `weekday` | Fails | Function 'weekday' requires Date, but received String (DataType: Utf8).. |
| `window` | Fails | Cannot resolve column `window.start`. Available columns: tab.a, tab.b |
| `window_time` | Fails | Cannot resolve column `window`. Available columns: tab.a, tab.b |

## Generator

Missing: `collations`, `sql_keywords`

| Function | Status | Details |
|---|---|---|
| `explode` | Partly | 1 of 4 examples. Missing: no function `explode` |
| `explode_outer` | Partly | 1 of 4 examples. Missing: no function `explode_outer` |
| `inline` | Partly | 1 of 4 examples. Missing: no function `inline` |
| `inline_outer` | Partly | 1 of 4 examples. Missing: no function `inline_outer` |
| `posexplode` | Partly | 1 of 4 examples. Missing: no function `posexplode` |
| `posexplode_outer` | Partly | 1 of 4 examples. Missing: no function `posexplode_outer` |
| `stack` | Fails | Generators such as stack are not supported in an expression |

## Hash

Same as Spark: `crc32`, `hash`, `md5`, `sha`, `sha1`, `sha2`, `xxhash64`


## JSON

Same as Spark: `get_json_object`, `json_array_length`

Missing: `from_json`, `json_object_keys`, `schema_of_json`

| Function | Status | Details |
|---|---|---|
| `json_tuple` | Different result | 1 columns, Spark gives 2 |
| `to_json` | Partly | 1 of 7 examples. Fails: Error during planning: The function 'to\_json' expected 1 arguments but received 2. |

## Lambda

Same as Spark: `filter`

Missing: `aggregate`, `exists`, `forall`, `map_filter`, `map_zip_with`, `reduce`, `transform`, `transform_keys`, `transform_values`, `zip_with`

| Function | Status | Details |
|---|---|---|
| `array_sort` | Fails | array\_sort is not a higher-order function, so it cannot take a lambda |

## Map

Same as Spark: `map`, `map_entries`, `map_from_arrays`, `map_from_entries`, `map_keys`, `map_values`, `str_to_map`

Missing: `map_concat`, `map_contains_key`


## Math

Same as Spark: `*`, `+`, `-`, `/`, `acos`, `acosh`, `asin`, `asinh`, `atan`, `atan2`, `atanh`, `bin`, `bround`, `cbrt`, `cos`, `cosh`, `cot`, `csc`, `degrees`, `exp`, `expm1`, `factorial`, `greatest`, `hex`, `hypot`, `least`, `ln`, `log`, `log10`, `log1p`, `log2`, `negative`, `pi`, `pmod`, `positive`, `pow`, `power`, `radians`, `rand`, `randn`, `random`, `rint`, `sec`, `sin`, `sinh`, `sqrt`, `tan`, `tanh`, `width_bucket`

Missing: `conv`, `e`, `sign`, `try_add`, `try_divide`, `try_mod`, `try_multiply`, `try_subtract`, `uniform`

| Function | Status | Details |
|---|---|---|
| `%` | Partly | 1 of 2 examples. Different type: `decimal(11,1)`, Spark gives `decimal(2,1)` |
| `abs` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'abs' expects Numeric but received Interval(YearMonth). |
| `ceil` | Partly | 2 of 4 examples. Fails: Error during planning: Function 'ceil' expects 1 arguments but received 2. |
| `ceiling` | Partly | 2 of 4 examples. Fails: Error during planning: Function 'ceil' expects 1 arguments but received 2. |
| `div` | Partly | 1 of 2 examples. Fails: Error during planning: Cannot get result type for temporal operation Interval(MonthDayNano) / Interval(MonthDayNa... |
| `floor` | Partly | 2 of 4 examples. Fails: Error during planning: Function 'floor' expects 1 arguments but received 2. |
| `mod` | Partly | 1 of 2 examples. Different type: `decimal(11,1)`, Spark gives `decimal(2,1)` |
| `round` | Different type | `decimal(2,1)`, Spark gives `decimal(2,0)` |
| `signum` | Partly | 1 of 2 examples. Fails: Error during planning: Failed to coerce arguments to satisfy a call to 'signum' function: coercion from Interval(... |
| `unhex` | Fails | There is no built-in encoding named 'UTF-8', currently supported encodings are: base64, base64pad, hex |

## Other

Same as Spark: `bitmap_bit_position`, `bitmap_bucket_number`, `bitmap_count`, `raise_error`, `uuid`, `version`

Missing: `aes_decrypt`, `aes_encrypt`, `approx_top_k_estimate`, `current_catalog`, `current_database`, `current_schema`, `current_user`, `hll_sketch_estimate`, `input_file_block_length`, `input_file_block_start`, `java_method`, `kll_sketch_get_n_bigint`, `kll_sketch_get_n_double`, `kll_sketch_get_n_float`, `kll_sketch_get_quantile_bigint`, `kll_sketch_get_quantile_double`, `kll_sketch_get_quantile_float`, `kll_sketch_get_rank_bigint`, `kll_sketch_get_rank_double`, `kll_sketch_get_rank_float`, `kll_sketch_to_string_bigint`, `kll_sketch_to_string_double`, `kll_sketch_to_string_float`, `monotonically_increasing_id`, `reflect`, `session_user`, `spark_partition_id`, `theta_sketch_estimate`, `try_aes_decrypt`, `try_reflect`, `typeof`, `user`

| Function | Status | Details |
|---|---|---|
| `assert_true` | Fails | Failed to coerce arguments to satisfy a call to 'assert\_true' function: coercion from Boolean to the signature Exact(Boolean, Utf8) failed. |
| `hll_union` | Fails | no function `hll_sketch_estimate` |
| `input_file_name` | Fails | input\_file\_name() is source dependent and cannot be evaluated directly |
| `kll_sketch_merge_bigint` | Fails | no function `kll_sketch_to_string_bigint` |
| `kll_sketch_merge_double` | Fails | no function `kll_sketch_to_string_double` |
| `kll_sketch_merge_float` | Fails | no function `kll_sketch_to_string_float` |
| `theta_difference` | Fails | no function `theta_sketch_estimate` |
| `theta_intersection` | Fails | no function `theta_sketch_estimate` |
| `theta_union` | Fails | no function `theta_sketch_estimate` |

## Predicate

Same as Spark: `!`, `<`, `<=`, `<=>`, `=`, `==`, `>`, `>=`, `and`, `equal_null`, `in`, `isnan`, `not`, `or`, `regexp_like`

Missing: `isnotnull`, `isnull`, `regexp`, `rlike`

| Function | Status | Details |
|---|---|---|
| `ilike` | Partly | 2 of 4 examples. Fails: Error during planning: Cannot resolve column `S`. Available columns: none |
| `like` | Partly | 2 of 4 examples. Fails: Error during planning: Cannot resolve column `S`. Available columns: none |

## String

Same as Spark: `ascii`, `base64`, `char`, `char_length`, `character_length`, `chr`, `concat_ws`, `contains`, `elt`, `encode`, `find_in_set`, `format_string`, `initcap`, `instr`, `is_valid_utf8`, `len`, `length`, `lower`, `ltrim`, `luhn_check`, `make_valid_utf8`, `octet_length`, `printf`, `quote`, `repeat`, `replace`, `right`, `rtrim`, `soundex`, `space`, `split_part`, `substr`, `substring`, `substring_index`, `to_binary`, `translate`, `trim`, `try_to_binary`, `unbase64`, `upper`

Missing: `collation`, `format_number`, `lcase`, `mask`, `randstr`, `regexp_extract`, `regexp_extract_all`, `regexp_substr`, `sentences`, `split`, `to_number`, `try_to_number`, `try_validate_utf8`, `ucase`, `validate_utf8`

| Function | Status | Details |
|---|---|---|
| `bit_length` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'bit\_length' requires String, but received Binary (DataType: Binary). Hint: Binar... |
| `btrim` | Partly | 2 of 4 examples. Fails: Error during planning: Function 'btrim' failed to match any signature, errors: Error during planning: Function 'b... |
| `collate` | Fails | no function `collation` |
| `decode` | Fails | There is no built-in encoding named 'utf-8', currently supported encodings are: base64, base64pad, hex |
| `endswith` | Partly | 3 of 5 examples. Fails: Error during planning: Function 'ends\_with' requires String, but received Binary (DataType: Binary). Hint: Binary... |
| `left` | Partly | 1 of 2 examples. Different result: `Spa`, Spark gives `537061` |
| `levenshtein` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'levenshtein' expects 2 arguments but received 3. |
| `locate` | Partly | 1 of 3 examples. Missing: no function `locate` |
| `lpad` | Partly | 3 of 5 examples. Fails: Optimizer rule 'simplify\_expressions' failed caused by Failed to cast field 'lit' from Binary to Utf8View caused ... |
| `overlay` | Partly | 4 of 8 examples. Different result: `Spark_SQL`, Spark gives `537061726b5f53514c` |
| `position` | Partly | 1 of 3 examples. Different result: `0`, Spark gives `4` |
| `regexp_count` | Different type | `bigint`, Spark gives `int` |
| `regexp_instr` | Different type | `bigint`, Spark gives `int` |
| `regexp_replace` | Different result | `num-200`, Spark gives `num-num` |
| `rpad` | Partly | 3 of 5 examples. Fails: Optimizer rule 'simplify\_expressions' failed caused by Failed to cast field 'lit' from Binary to Utf8View caused ... |
| `startswith` | Partly | 3 of 5 examples. Fails: Error during planning: Function 'starts\_with' requires String, but received Binary (DataType: Binary). Hint: Bina... |
| `to_char` | Partly | 1 of 9 examples. Fails: Error during planning: Execution error: Function 'to\_char' user-defined coercion failed with: This feature is not... |
| `to_varchar` | Partly | 1 of 9 examples. Fails: Error during planning: Execution error: Function 'to\_varchar' user-defined coercion failed with: This feature is ... |

## Struct

Same as Spark: `named_struct`, `struct`


## Table

Same as Spark: `range`


## URL

Same as Spark: `parse_url`, `try_parse_url`, `try_url_decode`, `url_decode`, `url_encode`


## Variant

Missing: `parse_json`, `schema_of_variant`, `schema_of_variant_agg`, `to_variant_object`, `try_parse_json`, `try_variant_get`, `variant_get`

| Function | Status | Details |
|---|---|---|
| `is_variant_null` | Fails | no function `parse_json` |
| `variant_explode` | Fails | no function `parse_json` |
| `variant_explode_outer` | Fails | no function `parse_json` |

## Window

Same as Spark: `cume_dist`, `lag`, `lead`, `nth_value`

| Function | Status | Details |
|---|---|---|
| `dense_rank` | Fails | The function 'dense\_rank' expected zero argument but received 1. |
| `ntile` | Different type | `decimal(20,0)`, Spark gives `int` |
| `percent_rank` | Fails | The function 'percent\_rank' expected zero argument but received 1. |
| `rank` | Fails | The function 'rank' expected zero argument but received 1. |
| `row_number` | Different type | `decimal(20,0)`, Spark gives `int` |

## XML

Missing: `from_xml`, `schema_of_xml`, `to_xml`, `xpath`, `xpath_boolean`, `xpath_double`, `xpath_float`, `xpath_int`, `xpath_long`, `xpath_number`, `xpath_short`, `xpath_string`

<!-- End of the part written by tests/coverage/coverage.py. -->
