# VEF ABI Headers

These headers define the **binary interface** (ABI) between the VillageSQL
server and extension `.so` files. They are the contract enforced at load
time.

## Don't write code against these headers

If you are writing an extension, use the C++ API in `<villagesql/vsql.h>`
instead. The ABI headers define raw C structs and function-pointer
signatures (`vef_invalue_t`, `vef_vdf_func_t`, etc.) that are intentionally
minimal and ergonomically poor — the API is what makes them usable.

The ABI exists so:

- The server and extension `.so` files can be compiled separately and still
  agree on memory layout and calling conventions.
- An extension built against an older protocol version keeps working when
  loaded by a newer server, via protocol negotiation.

## Stability

The ABI's stability story is governed by **protocol versions**, not by the
SDK release cadence. See [../../../API_ABI.md](../../../API_ABI.md) for the full
distinction between API and ABI and how each evolves.

Concretely:

- `stable_sdk/v{N}/` snapshots are the frozen ABI surface for protocol N.
  An extension compiled against a frozen snapshot must continue to load on
  all future server versions.
- Compile-time checks in `unittest/gunit/villagesql/` pin the layout of every
  stable protocol: `abi_v{N}_check-t.cc` checks each frozen snapshot, and
  `abi_dev_check-t.cc` checks that these headers keep every stable offset.
  When you add a field to these headers, record it and its struct's new size
  in `abi_dev_layout.inc`. Never edit a stable `abi_v{N}_layout.inc`.
- Headers under `abi/preview/` follow the same ABI rules as the rest. None is
  released yet, so each can still change in place. Their API follows the
  preview-capability rules in [../preview/README.md](../preview/README.md).
- Headers under `abi/legacy/` hold the preview registry forms of the features
  the Rust SDK uses at protocols 3 and 5. They are frozen, because the released
  crate vendors them, and `abi_dev_layout.inc` checks their exact sizes. This
  SDK does not use them. They are removed once the Rust SDK moves to slots.
- [How the ABI evolves](../../../API_ABI.md#how-the-abi-evolves) says what
  may change while an entry is dev and after it is released.

## Type parameter text

Custom-type and custom-index parameter names and values must be valid utf8mb3
without embedded NUL because the ABI uses NUL-terminated strings. Supplementary
Unicode characters are rejected, including when loading stored parameter JSON.
A type from an extension built before `VEF_PROTOCOL_6` accepts any UTF-8
instead. The server converts SQL input from the client charset to UTF-8 and
validates it against the type's rule; extensions must supply text that follows
it. The server trims surrounding ASCII spaces and lowercases names and values.
Names are sorted and checked for duplicates using the fixed
`utf8mb4_0900_ai_ci` collation (case- and accent-insensitive). Extensions
cannot configure this collation.

From `VEF_PROTOCOL_6`, `vef_type_params_t` also carries a `token`: a number
that stands for the parameter names and values. Until the server shuts down,
two `vef_type_params_t` with the same non-zero token have the same names and
values, so an extension can keep what it parsed from the parameters under that
number and skip the strings on later calls. Different tokens do not mean
different parameters. A token of 0 means there is none; the names and values
are always passed as well. The field sits in what was padding, so no layout
changed, but a server at a lower protocol leaves it unset: read it only when
`vef_register_arg_t::protocol` is `VEF_PROTOCOL_6` or later. The server does
not read the token in parameters the extension writes (the `type_params` of
`vef_vdf_result_t`), because an older extension leaves it unset there.

## STRING and BINARY values

A `VEF_TYPE_STRING` value is text in utf8mb4. From `VEF_PROTOCOL_5`, the server
converts a STRING argument from whatever charset it is in; an argument in the
binary charset must already be valid UTF-8, or the statement fails. An
extension at an older protocol gets an argument's bytes as they are. A STRING
result must be utf8mb4, and the server labels it `utf8mb4_bin`. From
`VEF_PROTOCOL_6`, a VDF's STRING result that is not valid utf8mb4 fails the
statement with `ER_INVALID_CHARACTER_STRING`; an extension at an older protocol
has its result's bytes passed on as they are.

A `VEF_TYPE_BINARY` value (protocol >= `VEF_PROTOCOL_5`) is raw bytes. A BINARY
argument arrives exactly as the caller supplied it, whatever its charset, and a
BINARY result is labelled `binary`. Use it for data that is not text, such as a
hash or a serialized structure.

A custom type may also declare `from_binary_vdf_name` (protocol >=
`VEF_PROTOCOL_5`), an encode with signature `(BINARY) -> CUSTOM(this type)`
that builds a value from its binary form, next to the required encode from
text. It is registered as the SQL function `TYPE::from_binary`. As with the
encode from text, a parameterized type's parameters are inferred from a
constant argument. The server uses it for a hex or bit literal that becomes a
value of the type (`0x0102`, `X'0102'`, `b'1010'`), since that syntax writes
the bytes themselves. Any other value is text, converted to utf8mb4 for the
encode from text, also when it is in the binary charset: a `_binary` string
(`_binary 0x0102` included), a literal under `SET NAMES binary`, a parameter
bound as a BLOB, or a `VARBINARY` column. Clients send text in the binary
charset (Connector/ODBC binds a wide-character string as a BLOB, and mydumper
restores with `SET NAMES binary`), so such a value must be valid UTF-8 and is
never read as the binary form. To build a value from the binary form of a
non-literal, call `TYPE::from_binary` on it. For a type
without `from_binary`, a hex or bit literal is an error rather than being read
as text, so adding `from_binary` later never changes what existing input means.
This applies to the types of an extension built against protocol >= 5. A type
of an extension built against an earlier protocol, which cannot declare
`from_binary`, keeps receiving a value in the binary charset, a hex or bit
literal included, in its encode from text, as its bytes.

The inverse is `to_binary_vdf_name` (protocol >= `VEF_PROTOCOL_5`), a decode
with signature `(CUSTOM(this type)) -> BINARY` that returns a value's binary
form, next to the required decode to text. It is registered as the SQL
function `TYPE::to_binary`. The server does not call it itself: a custom type
value is never converted implicitly to a string or to the binary charset, so
`TYPE::to_binary` and `TYPE::to_string` are how a value leaves in either form.
The binary form it returns reaches clients and other servers, so it is the same
on every platform: the type defines the byte order of its multi-byte numbers
(TVECTOR uses little-endian floats), whatever the byte order of the host.

The encode from text must read the decode to text's output back to the same
bytes: `from_string(to_string(v))` is `v` for every value `v`. The same holds
for `from_binary(to_binary(v))` when the type declares both. The server relies
on this. A view stores a literal of the type as its `to_string` text and runs
`from_string` on that text each time the view is used, and mysqldump writes
each value as that text for the restore to read. A type that fails this, for
example by printing a float with too few digits, makes a view compare against
a different value and a restore store a different value, without any error.
The text stays in a view or a dump after the extension is updated, so each
version must also read the text that earlier versions of the type wrote.

### SQL result collation

Scalar and aggregate VDF STRING results use the fixed `utf8mb4_bin` collation,
independent of argument and connection collations. This includes
STRING-returning type-associated VDFs such as `TYPE::to_string`, as well as
functions with mixed input collations or no text arguments. The server does not
automatically convert the returned UTF-8 text back to an input's charset.

When `utf8mb4_bin` is used for comparison, case and accents are significant:
`'A'` differs from `'a'`, and `'e'` differs from `'é'`. Trailing spaces are
ignored in equality comparisons (`'a' = 'a '`), grouping, and DISTINCT. This
does not remove spaces from the returned text. Trailing spaces remain
significant in LIKE.

The result has COERCIBLE derivation (4), the same collation precedence as a
string literal. Normal MySQL collation aggregation still applies: for example,
a column's collation has stronger precedence. A fixed result collation therefore
does not force every comparison involving the result to use `utf8mb4_bin`.

Callers can apply COLLATE to the result to select different comparison rules.
For a STRING-returning VDF named `my_extension.transform`, for example:

```sql
SELECT my_extension.transform('Hello') COLLATE utf8mb4_0900_ai_ci;
```

Applying COLLATE to an argument does not select the VDF result's collation.

### Assignment and client conversion

The result's internal charset is separate from its destination. MySQL converts
text to an existing column's charset on assignment and to
`character_set_results` when sending it to the client. Setting
`character_set_results` to NULL or binary disables that client conversion.
Extensions must still return UTF-8; they should not convert STRING results to
the client's charset themselves. Characters that the destination charset cannot
represent become `?` when sent to the client, and are rejected on column
assignment in strict mode.

CREATE TABLE AS SELECT inherits the expression's charset/collation unless
overridden. Once stored, the value has column collation precedence rather than
the VDF expression's COERCIBLE precedence.

## Constant arguments in prerun

From `VEF_PROTOCOL_5`, a prerun sees the value of each constant argument in
`const_args`: an argument the server can evaluate before the first row, such
as a literal, `CAST(NULL AS SIGNED)` or a prepared-statement parameter. A
subquery is never a constant here. Each value is the `vef_invalue_t` the VDF
will receive for that argument, of any type, and `const_args[i]` is NULL for an
argument that is not a constant.

An argument's type is always the type it arrives as, so a NULL literal is a
STRING with `is_null` set. A prerun that admits NULL checks that rather than
admitting every STRING. An extension at an older protocol gets no
`const_args`. The older `deprecated_const_values` and
`deprecated_const_lengths` are never filled.
