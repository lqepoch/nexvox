# Cognito access-token identity

Status: proposed for Phase 1 architecture review.

## Decision
Issuer+subject lookup, pinned recipient/client and local short session generation distinct from GameLift PlayerSession. Reject unconfigured issuers/scopes; separate service identity.

## Consequence and acceptance
Synthetic token verification and revoked-but-not-expired session denial with bounded JWKS cache.
