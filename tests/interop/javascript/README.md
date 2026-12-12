# Opt-in official JavaScript SDK WSS proof

This Linux probe uses checked official Centrifuge JavaScript SDK **5.4.0** over
stock Node **24.24.0** WebSocket against the actual local NexVox executable. It
does not install npm packages, use a runtime CDN, or add an application
dependency. Use a previously verified official Node executable (see
[the CI Node pin](../../../.github/workflows/sdk-checks.yml)) and a local copy of
[the official npm release archive](https://registry.npmjs.org/centrifuge/-/centrifuge-5.4.0.tgz).
The Go harness verifies the published archive SHA-512 and the exact prebundled
`package/dist/centrifuge.js` SHA-256 before loading only that member.

```sh
NEXVOX_JS_WSS_NODE=/absolute/path/to/verified/node \
NEXVOX_JS_WSS_ARCHIVE=/absolute/path/to/centrifuge-5.4.0.tgz \
go test -mod=readonly -race ./internal/platform/devhost \
  -run '^TestActualNexVoxOfficialJavaScriptTradeWSS$' -count=3 -timeout=75s
```

The fixture generates its own owner-only loopback certificate and unrelated CA.
Fresh credentials-free processes verify a typed stock TLS failure with default
and wrong-only trust, then observe the official SDK's WSS error before application
admission. A third process trusts only the correct CA, enforces owner/player
role separation and tenant scope on HTTPS, denies raw socket publish, and
checks the exact native JSON WSS message ID and body against the real broker
confirmation. No system trust mutation or TLS verification bypass is used.
This is a Node/native JSON loopback proof, not browser, Protobuf, deployment,
or peer delivery evidence beyond the one observed local subscription.
