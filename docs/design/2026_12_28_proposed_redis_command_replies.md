# Encode Redis command metadata replies by shape

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Parsed replies

The Redis client decodes both bulk and simple strings as Go strings.
The proxy must recover the right RESP2 representation from the documented
COMMAND reply shape. Share the array type check, header emission and
ordinary-value fallback. Keep field positions, nested key specifications,
subcommands and key/flags pairs explicit in their respective encoders.

Validate a complete status array before writing its header. A malformed
array or pair must still take its existing generic encoding path, without
partial output or duplicate headers. Keep the upstream error handling and
the representation of missing entries unchanged.

## Verification

Compare encoded RESP bytes for valid and malformed metadata, nested
entries, unknown values, empty and nil arrays, mixed element types and
errors. Run proxy tests under the race detector and the scheduled Jepsen
stress suite.
