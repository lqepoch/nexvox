# Offline secret checks

The CI job uses the [official Gitleaks v8.30.1 Linux x64 release](https://github.com/gitleaks/gitleaks/releases/tag/v8.30.1), verifies its [published asset SHA-256](https://github.com/gitleaks/gitleaks/releases/expanded_assets/v8.30.1), then runs inside an isolated network namespace and without checkout credentials. Every run first verifies that an inert synthetic match is detected.

The gate scans patches reachable from the checked-out commit, including merge-parent diffs and additions later removed. It rejects shallow checkouts and copies only the committed HEAD ancestry to an isolated bare repository, so untracked files or a working-tree ignore file do not affect it. The scanner uses its pinned default rules, with no project config, baseline, or inline suppression. It does not upload a report, verify credentials against a provider, or print raw scanner output. Only generic status appears.

## Reviewed historical fixture

One immutable finding is excepted: [commit `fa354bbd33be4ea496a0584a683b2161d1056dd96bcfb3c056a88df168aa2bbc`, `internal/infrastructure/dynamo/layout_test.go:16`](https://github.com/lqepoch/nexvox/blob/fa354bbd33be4ea496a0584a683b2161d1056dd96bcfb3c056a88df168aa2bbc/internal/infrastructure/dynamo/layout_test.go#L16), rule `generic-api-key`. The golden token is the first 32 hex characters of the length-prefixed SHA-256 over the synthetic table, receipt and message keys, intent digest, and acceptance timestamp. Independent regeneration from the fixture inputs matched the golden value. It is a deterministic request-idempotency fixture, not an authentication credential.

The scanner writes only this exact commit/path/rule/line fingerprint, after verifying the historical blob bytes. It does not suppress the same text introduced by a different commit or at a different path or line. Project ignore files, inline suppression and broad baselines remain disabled.

To run the same gate locally, download the pinned release from the link above, verify its published archive digest, and extract the binary. From a full NexVox checkout:

```bash
tools/secret-scan/verify.sh /absolute/path/to/gitleaks "$PWD"
```

A finding fails the check without exposing its contents. Do not paste suspected credentials into GitHub output or chats; follow your credential rotation and incident process. This is a heuristic text-patch check, not proof the repository contains no credentials. Refs not reachable from HEAD, ignored material under the stock rules, binary payloads, nested archives, and external services are outside this gate. This workflow does not configure a required branch check; if enforcement is needed, configure it independently of pull requests.
