package preflight

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"
)

func deploymentFixture(t *testing.T) (deploymentAnchor, detachedDeploymentApproval, ed25519.PrivateKey, []byte, time.Time) {
	t.Helper()
	now := time.Unix(1_800_000_000, 0).UTC()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	candidate := []byte("opaque reviewed candidate\n")
	sum := sha256.Sum256(candidate)
	anchor := deploymentAnchor{anchorSchema, "owned-stage", 6, 10, []deploymentSigningKey{{"current", hex.EncodeToString(public)}}}
	approval := detachedDeploymentApproval{approvalSchema, "nexvox", anchor.Environment, Standalone, "release-review", "current",
		anchor.Epoch, anchor.MinSequence, now.Unix() - 1, now.Unix() + 10, hex.EncodeToString(sum[:])}
	return anchor, approval, private, candidate, now
}

func marshalDeploymentFixture(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestDeploymentSignaturePinsExactCandidateAndPolicy(t *testing.T) {
	for _, name := range []string{"approved", "other bytes", "tampered manifest", "wrong product", "wrong environment", "wrong profile",
		"wrong subject", "wrong key", "old epoch", "rolled back", "expired", "future", "overlong", "duplicate", "unknown", "trailing", "oversize"} {
		t.Run(name, func(t *testing.T) {
			anchor, document, signer, candidate, now := deploymentFixture(t)
			switch name {
			case "wrong product":
				document.Product = "other"
			case "wrong environment":
				document.Environment = "other"
			case "wrong profile":
				document.Profile = "other"
			case "wrong subject":
				document.Subject = "not a bounded tag"
			case "wrong key":
				document.KeyID = "unconfigured"
			case "old epoch":
				document.Epoch--
			case "rolled back":
				document.Sequence--
			case "expired":
				now = time.Unix(document.Expires, 0)
			case "future":
				document.Issued = now.Unix() + 1
			case "overlong":
				document.Expires += maxApprovalAgeSec
			case "other bytes":
				candidate = append(candidate, '\n')
			case "oversize":
				candidate = make([]byte, maxCandidateBytes+1)
			}
			body := marshalDeploymentFixture(t, document)
			switch name {
			case "duplicate":
				body = append(body[:len(body)-1], []byte(`,"sequence":10}`)...)
			case "unknown":
				body = append(body[:len(body)-1], []byte(`,"unknown":0}`)...)
			case "trailing":
				body = append(body, '\n')
			}
			signature := ed25519.Sign(signer, append([]byte(approvalDomain), body...))
			if name == "tampered manifest" {
				body = marshalDeploymentFixture(t, detachedDeploymentApproval{approvalSchema, "nexvox", anchor.Environment,
					Standalone, "different-but-valid", "current", document.Epoch, document.Sequence, document.Issued, document.Expires, document.CandidateSHA256})
			}
			proof, valid := verifyDetachedDeployment(marshalDeploymentFixture(t, anchor), body, signature, now)
			candidateHash := sha256.Sum256(candidate)
			match := valid && len(candidate) <= maxCandidateBytes && proof.CandidateSHA256 == hex.EncodeToString(candidateHash[:])
			if match != (name == "approved") {
				t.Fatal("unexpected offline artifact match")
			}
		})
	}
}

func TestDeploymentVerifierUsesOneFixedAnchorAndFinalExpiry(t *testing.T) {
	anchor, approval, key, candidate, now := deploymentFixture(t)
	body := marshalDeploymentFixture(t, approval)
	fixtures := map[string]deploymentFile{
		trustRootPath: {marshalDeploymentFixture(t, anchor), 1, 1},
		"/candidate":  {candidate, 1, 2},
		"/approval":   {body, 1, 3},
		"/signature":  {ed25519.Sign(key, append([]byte(approvalDomain), body...)), 1, 4},
	}
	calls := 0
	read := func(ctx context.Context, path string, limit int, trusted bool) (deploymentFile, error) {
		t.Helper()
		expected := []string{trustRootPath, "/approval", "/signature", "/candidate"}
		if calls >= len(expected) || path != expected[calls] || trusted != (calls == 0) || !deploymentLookupCurrent(ctx) {
			t.Fatal("read escaped the four exact inputs or used improper trust")
		}
		calls++
		return fixtures[path], nil
	}
	verify := func(clock func() time.Time) bool {
		calls = 0
		return verifyDeploymentPaths(t.Context(), read, "/candidate", "/approval", "/signature", clock)
	}
	if !verify(func() time.Time { return now }) || calls != 4 {
		t.Fatal("approved artifacts did not complete")
	}
	samples := 0
	if verify(func() time.Time {
		samples++
		if samples == 3 {
			return time.Unix(approval.Expires, 0)
		}
		return now
	}) {
		t.Fatal("approval expired before final evidence was issued")
	}
	validSignature := fixtures["/signature"]
	fixtures["/signature"] = deploymentFile{make([]byte, ed25519.SignatureSize), 1, 4}
	if verify(func() time.Time { return now }) || calls != 3 {
		t.Fatal("unapproved signature reached candidate read")
	}
	fixtures["/signature"] = validSignature
	alias := fixtures["/candidate"]
	alias.ino = fixtures["/approval"].ino
	fixtures["/candidate"] = alias
	if verify(func() time.Time { return now }) {
		t.Fatal("role files unexpectedly alias the same inode")
	}
}

func TestReviewedDeploymentOwnsAuthenticatedCandidateBytes(t *testing.T) {
	anchor, signed, key, raw, now := deploymentFixture(t)
	want := string(raw)
	signed.Subject = "receiver-gateway-v1"
	body := marshalDeploymentFixture(t, signed)
	fixtures := map[string]deploymentFile{
		trustRootPath: {marshalDeploymentFixture(t, anchor), 1, 1},
		"/candidate":  {raw, 1, 2},
		"/approval":   {body, 1, 3},
		"/signature":  {ed25519.Sign(key, append([]byte(approvalDomain), body...)), 1, 4},
	}
	reads := 0
	proof, ok := readReviewedDeployment(t.Context(), func(_ context.Context, path string, _ int, _ bool) (deploymentFile, error) {
		reads++
		return fixtures[path], nil
	}, "/candidate", "/approval", "/signature", func() time.Time { return now })
	if !ok || reads != 4 || proof.scope.Subject != signed.Subject || proof.scope.Profile != Standalone {
		t.Fatal("reviewed startup was not authenticated")
	}
	raw[0] ^= 0xff
	if string(proof.candidate) != want {
		t.Fatal("approved startup shared mutable input bytes")
	}
}
