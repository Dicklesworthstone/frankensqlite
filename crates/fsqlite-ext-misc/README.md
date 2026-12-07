# fsqlite-ext-misc

Miscellaneous extensions for FrankenSQLite: generate_series, decimal arithmetic, and UUID generation.

## Overview

This crate bundles three independent extension families that do not warrant their own crates:

1. **generate_series(START [, STOP [, STEP]])**: A table-valued function (virtual table) that generates a sequence of integers, commonly used in joins and CTEs for generating test data or numeric ranges. `START` is required, `STOP` defaults to `4294967295`, and `STEP=0` is treated as `1` to match SQLite.

2. **Decimal arithmetic**: SQLite's `ext/misc/decimal.c`, ported: exact arbitrary-precision decimals kept as text. Functions: `decimal` and `decimal_exp` (1 or 2 arguments), `decimal_add`, `decimal_sub`, `decimal_mul`, `decimal_cmp`, `decimal_pow2`, and the `decimal_sum` aggregate and window function. The `decimal` collation compares text as numbers.

3. **UUID generation**: `uuid()` generates random UUID v4 strings. `uuid_str` and `uuid_blob` take a UUID given either as text or as a 16-byte blob and return its canonical string or its 16-byte blob. As in SQLite's `ext/misc/uuid.c`, the text may be wrapped in braces and may have a `-` before any byte pair, and any other input returns NULL rather than an error.

This crate depends on `fsqlite-types`, `fsqlite-error`, `fsqlite-func` (for scalar function and virtual table traits), and `tracing`.

## Key Types

- `GenerateSeriesTable` - Virtual table implementation for `generate_series()` (implements `VirtualTable`)
- `GenerateSeriesCursor` - Cursor for iterating over a generated integer series (implements `VirtualTableCursor`)
- `DecimalFunc` - Scalar function converting a value to exact decimal text
- `DecimalAddFunc` - Scalar function for exact decimal addition
- `DecimalSubFunc` - Scalar function for exact decimal subtraction
- `DecimalMulFunc` - Scalar function for exact decimal multiplication
- `DecimalCmpFunc` - Scalar function for exact decimal comparison
- `UuidFunc` - Scalar function generating random UUID v4 strings
- `UuidStrFunc` - Scalar function converting a 16-byte blob to a UUID string
- `UuidBlobFunc` - Scalar function converting a UUID string to a 16-byte blob

## Key Functions

- `extension_name()` - Returns `"misc"`
- `register_misc_scalars(registry)` registers the scalar functions and both forms of `decimal_sum`.

## Exact sums

`decimal_sum(x)` returns decimal text, as SQLite's `ext/misc/decimal.c` does.
Like `decimal_add`, it uses each operand's text representation, so store
high-precision values as text to preserve every digit. The result keeps the
longest fraction among its inputs (`1.000 + 2` is `3.000`). NULL inputs are
skipped and text that is not a number counts as 0, so a group of only NULLs
sums to `0`. With no input rows at all the result is NULL.

```sql
WITH amounts(id, x) AS (VALUES (1, '1e30'), (2, '1'), (3, '-1e30'))
SELECT id, decimal_sum(x) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING)
FROM amounts ORDER BY id;
```

## Dependencies

- `fsqlite-types`
- `fsqlite-error`
- `fsqlite-func`
- `tracing`

## License

MIT
