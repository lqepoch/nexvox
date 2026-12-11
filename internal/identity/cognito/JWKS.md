# Trusted Cognito key refresh

`NewJWKSLoader` binds to the verifier's already-configured Cognito issuer. It supports the [documented original and updated issuer host forms](https://docs.aws.amazon.com/cognito/latest/developerguide/federation-endpoints.html) and their matching pool region. There is no discovery request, alternate URL input, request proxy, or redirect following. Verification remains network-free, including unknown token key IDs.

A trusted owner should call `Refresh` at startup (readiness must fail until keys are present) and on a bounded cadence comfortably shorter than `MaxKeyAge`. The loader coalesces concurrent requests and limits immediate retries. Each caller can stop waiting independently. A started shared request has its own fixed upper timeout and may finish after a caller cancels.

Each fetch is labelled with the trusted start time. A delayed result cannot replace a strictly newer snapshot; unsuccessful or expired fetches never extend its age. Verification may still use a previously validated snapshot until its original expiry. This package does not schedule refresh or prove availability against managed Cognito; tests use only a synthetic TLS fixture.
