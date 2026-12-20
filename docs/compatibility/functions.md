<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Functions

The built-in functions of Spark 4.1 and their aliases, checked with the examples in Spark's
documentation. [Spark coverage](README.md) says what the statuses mean.

Functions are resolved by name. The ones in this project's `src` and
[`crates/functions`](../../crates/functions/VENDORED.md) come first, then those of datafusion-spark, then
DataFusion's when it has a function of that name. `src/expand.rs` has those that are planned as other
expressions, such as `year`, which SQL that DataFusion plans itself cannot call. DataFusion's other names for a function that
datafusion-spark implements are not available, such as `array_has` and `list_has` for `array_contains`,
or `datetrunc` for `date_trunc`.

Lambda functions can be evaluated for elements that Spark skips. In ANSI mode,
`filter(a, x -> x != 0 AND 100 / x > 1)` gives a division by zero error if `a` has a 0. `exists` always
follows three-valued logic, whatever `spark.sql.legacy.followThreeValuedLogicInArrayExists` is.

Regular expressions are those of Java as far as [fancy-regex] has the same, with lookaround and
backreferences. `\d`, `\w` and `\s` match only ASCII, as in Java. `(?i)` also ignores the case of letters
outside ASCII, which Java's does only with `(?u)`.

`format_number` takes the patterns of `DecimalFormat` that have digits, commas and a point, with text
before and after them. Percentages, exponents and quotes are errors.

`rand` and `randn` with a seed repeat their values on every run, but not Spark's values.

`date_format`, `to_timestamp` and the other functions of datetime patterns take Spark's, except for `g`, full names of time zones
other than UTC (`zzzz`), and short names of zones that have none in the time zone database. These are errors.
So are the patterns that Spark accepts only with `spark.sql.legacy.timeParserPolicy` set to `LEGACY`, which
is ignored: parsing is always that of `CORRECTED`.

`percentile_approx` is exact and keeps every value of a group, whatever its accuracy argument.
`approx_count_distinct` ignores its second argument, and its estimates are not Spark's. Of values that are as
common, `mode` returns the least, where Spark returns any of them.

[fancy-regex]: https://docs.rs/fancy-regex

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

| Group | Same as Spark | Partly | Different type | Different result | Fails | Missing | Total |
|---|---|---|---|---|---|---|---|
| [Aggregate](#aggregate) | 53 | 11 |  |  | 10 | 2 | 76 |
| [Array](#array) | 23 | 1 | 1 |  |  |  | 25 |
| [Bitwise](#bitwise) | 13 |  |  |  |  |  | 13 |
| [CSV](#csv) |  |  |  |  |  | 3 | 3 |
| [Collection](#collection) | 3 | 2 | 1 |  |  |  | 6 |
| [Conditional](#conditional) | 11 |  |  |  |  |  | 11 |
| [Conversion](#conversion) | 13 |  |  |  | 1 |  | 14 |
| [Date and time](#date-and-time) | 47 | 14 | 3 | 1 | 7 | 3 | 75 |
| [Generator](#generator) |  | 6 |  |  | 1 | 2 | 9 |
| [Hash](#hash) | 7 |  |  |  |  |  | 7 |
| [JSON](#json) | 2 | 1 |  | 1 |  | 3 | 7 |
| [Lambda](#lambda) | 11 | 1 |  |  |  |  | 12 |
| [Map](#map) | 9 |  |  |  |  |  | 9 |
| [Math](#math) | 53 | 13 | 1 |  |  | 1 | 68 |
| [Other](#other) | 11 |  |  |  | 8 | 28 | 47 |
| [Predicate](#predicate) | 19 | 2 |  |  |  |  | 21 |
| [String](#string) | 54 | 13 |  |  | 1 | 5 | 73 |
| [Struct](#struct) | 2 |  |  |  |  |  | 2 |
| [Table](#table) | 1 |  |  |  |  |  | 1 |
| [URL](#url) | 5 |  |  |  |  |  | 5 |
| [Variant](#variant) |  |  |  |  | 3 | 7 | 10 |
| [Window](#window) | 6 |  |  |  | 3 |  | 9 |
| [XML](#xml) |  |  |  |  |  | 12 | 12 |
| **All** | 343 | 64 | 6 | 2 | 34 | 66 | 515 |

## Aggregate

Same as Spark: `any`, `any_value`, `approx_count_distinct`, `array_agg`, `avg`, `bit_and`, `bit_or`, `bit_xor`, `bitmap_and_agg`, `bitmap_construct_agg`, `bitmap_or_agg`, `bool_and`, `bool_or`, `collect_list`, `collect_set`, `corr`, `count`, `count_if`, `covar_pop`, `covar_samp`, `every`, `first`, `first_value`, `grouping`, `grouping_id`, `histogram_numeric`, `kurtosis`, `last`, `last_value`, `max`, `max_by`, `mean`, `min`, `min_by`, `regr_avgx`, `regr_avgy`, `regr_count`, `regr_intercept`, `regr_r2`, `regr_slope`, `regr_sxx`, `regr_sxy`, `regr_syy`, `skewness`, `some`, `std`, `stddev`, `stddev_pop`, `stddev_samp`, `try_sum`, `var_pop`, `var_samp`, `variance`

Missing: `approx_top_k`, `count_min_sketch`

| Function | Status | Details |
|---|---|---|
| `approx_percentile` | Partly | 2 of 4 examples. Different result: `0 years 1 mons`, Spark gives `INTERVAL '1' MONTH` |
| `approx_top_k_accumulate` | Fails | no function `approx_top_k_estimate` |
| `approx_top_k_combine` | Fails | no function `approx_top_k_accumulate` |
| `hll_sketch_agg` | Fails | no function `hll_sketch_estimate` |
| `hll_union_agg` | Fails | no function `hll_sketch_agg` |
| `kll_sketch_agg_bigint` | Fails | no function `kll_sketch_to_string_bigint` |
| `kll_sketch_agg_double` | Fails | no function `kll_sketch_to_string_double` |
| `kll_sketch_agg_float` | Fails | no function `kll_sketch_to_string_float` |
| `listagg` | Partly | 6 of 7 examples. Different result: `ba`, Spark gives `ab` |
| `median` | Partly | 1 of 2 examples. Fails: Error during planning: Execution error: Function 'median' user-defined coercion failed with: Error during plannin... |
| `mode` | Partly | 6 of 8 examples. Different result: `0 years 10 mons`, Spark gives `INTERVAL '10' MONTH` |
| `percentile` | Partly | 2 of 4 examples. Fails: Error during planning: Execution error: Function 'percentile' user-defined coercion failed with: Error during pla... |
| `percentile_approx` | Partly | 2 of 4 examples. Different result: `0 years 1 mons`, Spark gives `INTERVAL '1' MONTH` |
| `percentile_cont` | Partly | 1 of 2 examples. Fails: Error during planning: Execution error: Function 'percentile\_cont' user-defined coercion failed with: Error durin... |
| `percentile_disc` | Partly | 1 of 2 examples. Fails: Error during planning: Execution error: Function 'percentile\_disc' user-defined coercion failed with: Error durin... |
| `string_agg` | Partly | 6 of 7 examples. Different result: `ba`, Spark gives `ab` |
| `sum` | Partly | 2 of 3 examples. Fails: Execution error: [return\_type] SUM not supported for Null |
| `theta_intersection_agg` | Fails | no function `theta_sketch_agg` |
| `theta_sketch_agg` | Fails | no function `theta_sketch_estimate` |
| `theta_union_agg` | Fails | no function `theta_sketch_agg` |
| `try_avg` | Partly | 2 of 3 examples. Fails: Error during planning: Function 'avg' failed to match any signature, errors: Error during planning: Function 'avg... |

## Array

Same as Spark: `array`, `array_compact`, `array_contains`, `array_distinct`, `array_except`, `array_insert`, `array_intersect`, `array_join`, `array_max`, `array_min`, `array_position`, `array_prepend`, `array_remove`, `array_repeat`, `array_size`, `array_union`, `arrays_overlap`, `flatten`, `get`, `sequence`, `shuffle`, `slice`, `sort_array`

| Function | Status | Details |
|---|---|---|
| `array_append` | Partly | 2 of 3 examples. Different result: `2`, Spark gives `NULL` |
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

Same as Spark: `between`, `coalesce`, `if`, `ifnull`, `nanvl`, `nullif`, `nullifzero`, `nvl`, `nvl2`, `when`, `zeroifnull`


## Conversion

Same as Spark: `bigint`, `binary`, `boolean`, `cast`, `date`, `decimal`, `double`, `float`, `int`, `smallint`, `string`, `timestamp`, `tinyint`

| Function | Status | Details |
|---|---|---|
| `time` | Fails | Arrow type Time64(µs) has no Spark type |

## Date and time

Same as Spark: `add_months`, `convert_timezone`, `curdate`, `current_date`, `current_timezone`, `date_add`, `date_diff`, `date_format`, `date_from_unix_date`, `date_sub`, `dateadd`, `datediff`, `day`, `dayname`, `dayofmonth`, `dayofweek`, `dayofyear`, `from_unixtime`, `last_day`, `localtimestamp`, `make_date`, `make_dt_interval`, `month`, `monthname`, `months_between`, `next_day`, `now`, `quarter`, `timestamp_micros`, `timestamp_millis`, `timestamp_seconds`, `to_date`, `to_timestamp`, `to_timestamp_ltz`, `to_timestamp_ntz`, `to_unix_timestamp`, `trunc`, `try_to_date`, `try_to_timestamp`, `unix_date`, `unix_micros`, `unix_millis`, `unix_seconds`, `unix_timestamp`, `weekday`, `weekofyear`, `year`

Missing: `time_diff`, `try_make_interval`, `try_to_time`

| Function | Status | Details |
|---|---|---|
| `current_time` | Fails | Arrow type Time64(ns) has no Spark type |
| `current_timestamp` | Partly | 1 of 2 examples. Different type: `timestamp_ntz`, Spark gives `timestamp` |
| `date_part` | Partly | 4 of 8 examples. Fails: Error during planning: Function 'date\_part' failed to match any signature, errors: Error during planning: Functio... |
| `date_trunc` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `datepart` | Partly | 4 of 8 examples. Fails: Error during planning: Function 'date\_part' failed to match any signature, errors: Error during planning: Functio... |
| `extract` | Partly | 4 of 11 examples. Fails: Error during planning: Function 'date\_part' failed to match any signature, errors: Error during planning: Functi... |
| `from_utc_timestamp` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `hour` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'hour' requires Timestamp, but received Time(µs) (DataType: Time64(µs)).. |
| `make_interval` | Partly | 1 of 3 examples. Different result: '1211 mons 8 days 12 hours 30 mins 1.001001000 secs', Spark gives '100 years 11 months 8 days 12 hours... |
| `make_time` | Fails | Arrow type Time64(ns) has no Spark type |
| `make_timestamp` | Partly | 2 of 5 examples. Fails: Error during planning: Execution error: Function 'spark\_make\_timestamp' user-defined coercion failed with: Error ... |
| `make_timestamp_ltz` | Partly | 4 of 6 examples. Fails: Error during planning: Execution error: Function 'spark\_make\_timestamp' user-defined coercion failed with: Error ... |
| `make_timestamp_ntz` | Partly | 3 of 4 examples. Fails: Error during planning: Execution error: Function 'make\_timestamp\_ntz' user-defined coercion failed with: Error du... |
| `make_ym_interval` | Different result | `1 years 2 mons`, Spark gives `INTERVAL '1-2' YEAR TO MONTH` |
| `minute` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'minute' requires Timestamp, but received Time(µs) (DataType: Time64(µs)).. |
| `second` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'second' requires Timestamp, but received Time(µs) (DataType: Time64(µs)).. |
| `session_window` | Fails | Cannot resolve column `session_window.start`. Available columns: tab.a, tab.b |
| `time_trunc` | Fails | Arrow type Time64(µs) has no Spark type |
| `to_time` | Fails | Arrow type Time64(ns) has no Spark type |
| `to_utc_timestamp` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `try_make_timestamp` | Partly | 6 of 9 examples. Fails: Error during planning: Execution error: Function 'spark\_try\_make\_timestamp' user-defined coercion failed with: Er... |
| `try_make_timestamp_ltz` | Partly | 5 of 7 examples. Fails: Error during planning: Execution error: Function 'spark\_try\_make\_timestamp' user-defined coercion failed with: Er... |
| `try_make_timestamp_ntz` | Partly | 4 of 5 examples. Fails: Error during planning: Execution error: Function 'try\_make\_timestamp\_ntz' user-defined coercion failed with: Erro... |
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

Same as Spark: `aggregate`, `array_sort`, `exists`, `filter`, `forall`, `map_filter`, `map_zip_with`, `reduce`, `transform`, `transform_keys`, `transform_values`

| Function | Status | Details |
|---|---|---|
| `zip_with` | Partly | 2 of 3 examples. Different type: `array<struct<col1:string,col2:int>>`, Spark gives `array<struct<y:string,x:int>>` |

## Map

Same as Spark: `map`, `map_concat`, `map_contains_key`, `map_entries`, `map_from_arrays`, `map_from_entries`, `map_keys`, `map_values`, `str_to_map`


## Math

Same as Spark: `*`, `+`, `-`, `/`, `acos`, `acosh`, `asin`, `asinh`, `atan`, `atan2`, `atanh`, `bin`, `bround`, `cbrt`, `conv`, `cos`, `cosh`, `cot`, `csc`, `degrees`, `e`, `exp`, `expm1`, `factorial`, `greatest`, `hex`, `hypot`, `least`, `ln`, `log`, `log10`, `log1p`, `log2`, `negative`, `pi`, `pmod`, `positive`, `pow`, `power`, `radians`, `rand`, `randn`, `random`, `rint`, `sec`, `sin`, `sinh`, `sqrt`, `tan`, `tanh`, `try_mod`, `unhex`, `width_bucket`

Missing: `uniform`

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
| `sign` | Partly | 1 of 2 examples. Fails: Error during planning: Failed to coerce arguments to satisfy a call to 'signum' function: coercion from Interval(... |
| `signum` | Partly | 1 of 2 examples. Fails: Error during planning: Failed to coerce arguments to satisfy a call to 'signum' function: coercion from Interval(... |
| `try_add` | Partly | 5 of 6 examples. Different result: `3 years 0 mons`, Spark gives `INTERVAL '3' YEAR` |
| `try_divide` | Partly | 3 of 5 examples. Fails: Error during planning: Cannot get result type for temporal operation Interval(YearMonth) / Int32: Invalid argumen... |
| `try_multiply` | Partly | 2 of 3 examples. Fails: Error during planning: Cannot get result type for temporal operation Interval(YearMonth) \* Int32: Invalid argumen... |
| `try_subtract` | Partly | 5 of 6 examples. Different result: `1 years 0 mons`, Spark gives `INTERVAL '1' YEAR` |

## Other

Same as Spark: `assert_true`, `bitmap_bit_position`, `bitmap_bucket_number`, `bitmap_count`, `current_catalog`, `current_database`, `current_schema`, `raise_error`, `typeof`, `uuid`, `version`

Missing: `aes_decrypt`, `aes_encrypt`, `approx_top_k_estimate`, `current_user`, `hll_sketch_estimate`, `input_file_block_length`, `input_file_block_start`, `java_method`, `kll_sketch_get_n_bigint`, `kll_sketch_get_n_double`, `kll_sketch_get_n_float`, `kll_sketch_get_quantile_bigint`, `kll_sketch_get_quantile_double`, `kll_sketch_get_quantile_float`, `kll_sketch_get_rank_bigint`, `kll_sketch_get_rank_double`, `kll_sketch_get_rank_float`, `kll_sketch_to_string_bigint`, `kll_sketch_to_string_double`, `kll_sketch_to_string_float`, `monotonically_increasing_id`, `reflect`, `session_user`, `spark_partition_id`, `theta_sketch_estimate`, `try_aes_decrypt`, `try_reflect`, `user`

| Function | Status | Details |
|---|---|---|
| `hll_union` | Fails | no function `hll_sketch_estimate` |
| `input_file_name` | Fails | input\_file\_name() is source dependent and cannot be evaluated directly |
| `kll_sketch_merge_bigint` | Fails | no function `kll_sketch_to_string_bigint` |
| `kll_sketch_merge_double` | Fails | no function `kll_sketch_to_string_double` |
| `kll_sketch_merge_float` | Fails | no function `kll_sketch_to_string_float` |
| `theta_difference` | Fails | no function `theta_sketch_estimate` |
| `theta_intersection` | Fails | no function `theta_sketch_estimate` |
| `theta_union` | Fails | no function `theta_sketch_estimate` |

## Predicate

Same as Spark: `!`, `<`, `<=`, `<=>`, `=`, `==`, `>`, `>=`, `and`, `equal_null`, `in`, `isnan`, `isnotnull`, `isnull`, `not`, `or`, `regexp`, `regexp_like`, `rlike`

| Function | Status | Details |
|---|---|---|
| `ilike` | Partly | 2 of 4 examples. Fails: Error during planning: Cannot resolve column `S`. Available columns: none |
| `like` | Partly | 2 of 4 examples. Fails: Error during planning: Cannot resolve column `S`. Available columns: none |

## String

Same as Spark: `ascii`, `base64`, `char`, `char_length`, `character_length`, `chr`, `concat_ws`, `contains`, `decode`, `elt`, `encode`, `find_in_set`, `format_number`, `format_string`, `initcap`, `instr`, `is_valid_utf8`, `lcase`, `len`, `length`, `lower`, `ltrim`, `luhn_check`, `make_valid_utf8`, `mask`, `octet_length`, `printf`, `quote`, `regexp_count`, `regexp_extract`, `regexp_extract_all`, `regexp_instr`, `regexp_replace`, `regexp_substr`, `repeat`, `replace`, `right`, `rtrim`, `soundex`, `space`, `split`, `split_part`, `substr`, `substring`, `substring_index`, `to_binary`, `translate`, `trim`, `try_to_binary`, `try_validate_utf8`, `ucase`, `unbase64`, `upper`, `validate_utf8`

Missing: `collation`, `randstr`, `sentences`, `to_number`, `try_to_number`

| Function | Status | Details |
|---|---|---|
| `bit_length` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'bit\_length' requires String, but received Binary (DataType: Binary). Hint: Binar... |
| `btrim` | Partly | 2 of 4 examples. Fails: Error during planning: Function 'btrim' failed to match any signature, errors: Error during planning: Function 'b... |
| `collate` | Fails | no function `collation` |
| `endswith` | Partly | 3 of 5 examples. Fails: Error during planning: Function 'ends\_with' requires String, but received Binary (DataType: Binary). Hint: Binary... |
| `left` | Partly | 1 of 2 examples. Different result: `Spa`, Spark gives `537061` |
| `levenshtein` | Partly | 1 of 2 examples. Fails: Error during planning: Function 'levenshtein' expects 2 arguments but received 3. |
| `locate` | Partly | 1 of 3 examples. Missing: no function `locate` |
| `lpad` | Partly | 3 of 5 examples. Fails: Optimizer rule 'simplify\_expressions' failed caused by Failed to cast field 'lit' from Binary to Utf8View caused ... |
| `overlay` | Partly | 4 of 8 examples. Different result: `Spark_SQL`, Spark gives `537061726b5f53514c` |
| `position` | Partly | 1 of 3 examples. Different result: `0`, Spark gives `4` |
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

Same as Spark: `cume_dist`, `lag`, `lead`, `nth_value`, `ntile`, `row_number`

| Function | Status | Details |
|---|---|---|
| `dense_rank` | Fails | The function 'dense\_rank' expected zero argument but received 1. |
| `percent_rank` | Fails | The function 'percent\_rank' expected zero argument but received 1. |
| `rank` | Fails | The function 'rank' expected zero argument but received 1. |

## XML

Missing: `from_xml`, `schema_of_xml`, `to_xml`, `xpath`, `xpath_boolean`, `xpath_double`, `xpath_float`, `xpath_int`, `xpath_long`, `xpath_number`, `xpath_short`, `xpath_string`

<!-- End of the part written by tests/coverage/coverage.py. -->
