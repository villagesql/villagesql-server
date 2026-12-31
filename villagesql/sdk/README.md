# VillageSQL Extension Framework SDK

The VillageSQL Extension Framework (VEF) allows developers to extend
VillageSQL, including adding custom functions and types in a future-proof way.
Extensions are compiled as shared libraries (`.so`) and packaged as `.veb`
files that the server loads at runtime.

See `include/villagesql/extension.h` for the full C++ API and examples.

This SDK contains:

- Two Protocol Versions:
  - Stable (`/include` in the SDK bundle) - The most recent stable API.
    Extensions built against this API can be expected to work on any currently
    supported server version. It is copied from `villagesql/stable_sdk/v{N}`.
  - Unstable (`/include-dev` in the SDK bundle) - The in-development version of
    the API. The stable version is used by default for out of tree extensions.
    It is copied from `villagesql/sdk/include`.
    TODO(villagesql): Add documentation on how to develop extensions against
    unstable.
- CMake files - Used to build extension libraries and package veb files.
- A template project that can be the starting point for a VillageSQL Extension.

## SQL function name resolution

An unqualified call such as `func()` resolves in this order: MySQL native
functions, loadable UDFs, stored functions in the statement's default schema,
and then extension functions (VDFs). A stored function takes precedence even
if it rejects the arguments or the caller lacks EXECUTE permission. Multiple
extensions providing the same unqualified VDF name produce an ambiguity error
only when no stored function takes precedence.

An explicitly qualified call such as `extension.func()` prefers that
extension's VDF. If it has no matching VDF, normal `schema.func()`
stored-function resolution applies. This allows callers to select a particular
extension even when a schema with the same name contains a stored function of
that name.
VDFs can also be called without a default schema when their name is unambiguous.

## Protocol Versions

The VEF uses an explicit protocol version to manage compatibility between the
server and extensions. Both sides declare the highest protocol version they
support; the lower of the two is used for the session:

```
negotiated_protocol = min(server_max_protocol, extension_max_protocol)
```

This means an extension built against an old protocol continues to work with a
new server, and a new extension gracefully degrades when loaded by an old
server.

### Current Protocol Versions

| Version          | Status         | Notes                                                                                                                                                                                              |
| ---------------- | -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `VEF_PROTOCOL_1` | Deprecated     | Base protocol (stable as of v0.0.1). The server still accepts it.                                                                                                                        |
| `VEF_PROTOCOL_2` | Unsupported    | Was the unstable development version before being promoted to `VEF_PROTOCOL_3`. The server rejects extensions that declare this version, and no `stable_sdk/v2` snapshot exists.                  |
| `VEF_PROTOCOL_3` | Deprecated     | Stable as of v0.0.4. The server still accepts it. Adds the `deterministic` VDF attribute; VDF-based type operations (encode/decode/compare/hash and int_to_params/resolve_params name fields); a values pointer array; and the preview-capability system. |
| `VEF_PROTOCOL_4` | Unsupported    | Was the unstable development version before being promoted to `VEF_PROTOCOL_5`. The server rejects extensions that declare this version, and no `stable_sdk/v4` snapshot exists. |
| `VEF_PROTOCOL_5` | Stable         | Stable as of v0.0.8. Adds `variable_length` on `vef_type_desc_t`, for a type whose persisted size is decided per value; adds `bind_and_check_types` on `vef_func_desc_t`, an optional hook that resolves a call's type parameters at analysis time; adds `vef_postrun_result_t`, so postrun can report an error; adds `max_result_length` on `vef_func_desc_t` so a STRING or BINARY result column can be sized to the full value instead of the argument width; adds `on_init` / `on_deinit` on `vef_registration_t`, which move the extension's load and unload hooks to the server so they run with the extension's capabilities populated; adds `VEF_TYPE_BINARY`, raw bytes that are never converted, and a STRING argument then arrives as utf8mb4; adds `const_args` on `vef_prerun_args_t`, so a prerun sees the value of each constant argument, such as a NULL literal, as the VDF will receive it; adds `from_binary_vdf_name` and `to_binary_vdf_name` on `vef_type_desc_t`, an optional encode from and decode to a type's binary form. |
| `VEF_PROTOCOL_6` | In development | Adds `collect_aggregate_vdf_name` on `vef_type_desc_t` (builder: `collect_aggregate("name")`), naming the aggregate the server uses to collect rows into a value of the type for `RETURNING ... INTO` an array variable. Adds `binary_primary` on `vef_type_desc_t` (builder: `binary_primary()`), making the type's binary form its primary form, as for MySQL's `VECTOR`; a later version of the extension cannot turn it on or off for the type. A VDF's STRING result that is not valid utf8mb4 fails the statement; earlier protocols pass its bytes through. Adds `token` on `vef_type_params_t`, a number that identifies the parameter values, so an extension can find what it parsed from them without reading the strings on every call (the C++ SDK's parameter cache uses it). Source that initializes `vef_type_params_t` by position no longer compiles; see API_ABI.md. Adds slots: `vef_slot_header_t` and service slots on `vef_register_arg_t`, starting with `ping`. A capability reached through a slot needs no preview registry entry. |

The enum in `villagesql/sdk/include/villagesql/abi/types.h` is the source of
truth for protocol status; keep this table in sync with it.

### Version numbering model

Protocol version parity encodes stability:

- **Odd versions are stable** (`VEF_PROTOCOL_1`, `_3`, ...). Each odd version
  has a frozen snapshot under `villagesql/stable_sdk/v{ODD}/` and is accepted by
  the server forever.
- **Even versions are unstable/in-development** (`VEF_PROTOCOL_2`, `_4`, ...).
  Only one even version — the server's current one — exists at a time. It has no
  snapshot, and its ABI/API may still change.

Once a newer stable version exists, an older stable version is **deprecated**:
the server still accepts it, but new extensions should use the newest one. An
older unstable version is **unsupported**: the server rejects it.

The server advertises a single "current" version, `vef_server_protocol_version`
in `villagesql/veb/veb_file.cc`, set from `VEF_PROTOCOL_CURRENT` in
`abi/types.h`. At load time it negotiates
`min(server_version, extension_version)` and then enforces the parity rule (also
in `veb_file.cc`):

- An **odd** (stable) extension version is always accepted.
- An **even** (unstable) extension version is accepted only if it exactly
  matches the server's current version; any older even version is rejected as
  obsolete.

An extension at the current even version also needs
`vsql_allow_preview_extensions` turned on, because the dev ABI has no stability
between releases. See [preview/README.md](include/villagesql/preview/README.md).
MTR turns it on by default, since most test extensions are built with the dev
SDK.

There is currently **no minimum-supported-version floor** — every odd version
back to `VEF_PROTOCOL_1` is accepted.
TODO(villagesql-beta): Define a minimum supported stable version and enforce it
next to the parity check in `veb_file.cc`.

### Changing the ABI/API

Any changes to the ABI/API must be done in the Unstable/Development version of
the headers (`villagesql/sdk/include`), never in a frozen `stable_sdk/`
snapshot. New fields go at the **end** of the relevant descriptor struct,
guarded by a comment marking the minimum protocol required (e.g.,
`// protocol >= VEF_PROTOCOL_6`). An entry that will still be unfinished at the
next release is marked `// protocol >= VEF_PROTOCOL_UNRELEASED` instead, so the
roll carries it into the next dev protocol rather than releasing it. A slot
feature has one such marker, its `<FEATURE>_SLOT_PROTOCOL` macro, which its slot
fields follow. These macros are listed together in the SLOTS section of
`abi/types.h`. See
[API_ABI.md](API_ABI.md) for the full rules.

### Rolling the protocol version (stabilizing)

When the current unstable version `M` (even) is ready, it is **promoted** to the
next stable version `M+1` (odd), and a new unstable version `M+2` (even) is
opened for future work. A roll therefore adds *two* enum values, not one.

Worked example: PR #581 promoted the unstable `VEF_PROTOCOL_2` to stable
`VEF_PROTOCOL_3` and opened `VEF_PROTOCOL_4` as the new unstable version. Use
its diff as the reference for the full set of edit sites.

**1. Freeze the snapshot.** Stop changing `villagesql/sdk/` and copy its current
   contents to `villagesql/stable_sdk/v{M+1}/` (the new odd/stable snapshot),
   minus any entries the roll does not release (see
   [API_ABI.md](API_ABI.md#dev-and-released)). Even versions are never
   snapshotted, which is why there is no `stable_sdk/v2`. Give the snapshot a
   frozen `sdk_version.h` pinned to the version at which the protocol was
   stabilized (the same way `stable_sdk/v1` hard-codes its version in the
   `VEF_GENERATE_ENTRY_POINTS` macro). This is the value an extension sees when
   it builds directly against the frozen snapshot — which is exactly what the
   `abi_v{N}` compliance tests do, so they exercise the ABI as a pinned
   extension would. Do **not** copy the dev `sdk_version.h.in` template into the
   snapshot.

   The shipped SDK does not use that frozen value: when the SDK package is
   built, packaging overwrites `sdk_version.h` in both `include/` and
   `include-dev/` with one generated from the current release version (like
   `villagesql_config`'s `@SDK_VERSION@`), so an extension built against the SDK
   reports the release it was actually built from. The `sdk` test suite verifies
   this by building against the freshly-built SDK package.

**2. Add both enum values** to `vef_protocol_t` in
   `villagesql/sdk/include/villagesql/abi/types.h`: `VEF_PROTOCOL_{M+1}` (now
   stable) and `VEF_PROTOCOL_{M+2}` (new unstable). Mark the old even value `M`
   as unsupported, and the previous stable value `M-1` as deprecated.

**3. Bump the current version to `M+2`** by changing `VEF_PROTOCOL_CURRENT` in
   `abi/types.h`. It is the only place the current version is written: the
   server's advertised version (`vef_server_protocol_version` in
   `villagesql/veb/veb_file.cc`, which the parity check compares against) and
   the `reg.protocol` / `desc.protocol` the dev SDK registers
   (`detail/vef_register.h`) both use it. In the new `stable_sdk/v{M+1}`
   snapshot, `VEF_PROTOCOL_CURRENT` is `VEF_PROTOCOL_{M+1}`.
   `VEF_PROTOCOL_UNRELEASED` is defined as `VEF_PROTOCOL_CURRENT`, so the
   entries checked with it move to `M+2` and stay dev.

   Then retarget every remaining use of `VEF_PROTOCOL_M` outside `stable_sdk/`
   and the enum to `VEF_PROTOCOL_{M+1}`. These name the version a feature was
   added in, not the current version, so they do not use `VEF_PROTOCOL_CURRENT`:
   - Feature checks (`protocol >= VEF_PROTOCOL_M`) in the server and the builder
     headers.
   - Versions the SDK or server writes into a descriptor (e.g. the minimum
     protocol `detail/func_builder.h` reports for a function, and the
     `veb_register_type_v{M}.cc` registration, renamed to match).
   An `M` check still works after the roll, because the server rejects `M`, but
   leave none behind. `scripts/check_retired_protocols.sh` lists any that remain
   in code, tests and CMake files outside the enum and `stable_sdk/`. CI runs it
   on the lines each PR adds and on the whole tree after each push to main, so
   it also catches references from a branch opened before the roll. It does not
   check Markdown, so search the docs by hand. Their version history keeps the
   retired versions.

**4. Update the build** — point `STABLE_SDK_DIR` in `villagesql/CMakeLists.txt`
   at `stable_sdk/v{M+1}`, so the SDK package ships it. Add a
   `VILLAGESQL_STABLE_SDK_V{M-1}` line to the test environment it writes, and
   point the previous stable ABI suite's SDK-finding include at it.
   `villagesql/cmake/VsqlExtension.cmake` builds the fixtures that name an ABI
   against that ABI's snapshot, so they need no change.

**5. Update the tests.** This is the long tail:
   - Clone the previous stable ABI suite into a new
     `mysql-test/suite/villagesql/abi_v{M+1}/` (binary- and source-compat
     tests + the SDK-finding include).
   - Rename `unittest/gunit/villagesql/abi_dev_layout.inc` to
     `abi_v{M+1}_layout.inc`, add an `abi_v{M+1}_check-t.cc` that checks it
     and the earlier stable lists against the new snapshot (copy
     `abi_v{M-1}_check-t.cc`), include it from `abi_dev_check-t.cc` with the
     other stable lists, and start a new
     `abi_dev_layout.inc` holding only the current struct sizes.
   - Update expectations in the `extension` / `extension_registration` suites
     and `std_data/min_protocol_extension.cc`, plus the affected gunit tests
     (`type_context-t.cc`, `type_descriptor-t.cc`, `validate-t.cc`).

**6. Update external repos** — bundled extensions and the extension template —
   to build against the new stable API, and remove `use_dev_unstable` from any
   repo that no longer needs an unstable-only feature (i.e. everything it used
   is now in the newly-stabilized `stable_sdk/v{M+1}`).

**7. Update docs** — the protocol status table above and any references in
   [API_ABI.md](API_ABI.md).

TODO(villagesql): Decide how/when preview headers are published into the stable
SDK snapshot (e.g. only at release time).

The `stable_sdk/` snapshots are the source of truth for what extensions compiled
against a given protocol version can expect. An extension built from a frozen
snapshot must continue to load on all future server versions.
