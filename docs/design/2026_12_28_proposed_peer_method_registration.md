# Check peer method types at registration boundaries

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Typed registration

Six timestamp and two-group peer methods receive untyped payloads from
the session layer. Use a private generic registration helper for the
request and reply types. Validate concrete protobuf identity, a valid
message, unknown fields and the registered request group before invoking
method-specific predicates. Preserve request and reply envelope construction.

Keep admission versions, operation identifiers, membership, decision values,
leader terms, indexes, binding metadata and timestamp band constraints in
the corresponding method. Responses that depend on a request group must
check the original request. Keep the dedicated group and data group method
sets, handler installation and activation gates unchanged.

## Verification

Exercise all registrations, including wrong types, typed nils, unknown
fields, mismatched groups and invalid replies. Preserve the existing
format error and request correlation. Run peer-session and bootstrap
tests with the race detector and the scheduled Jepsen stress suite.
