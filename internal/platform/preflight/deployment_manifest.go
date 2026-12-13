package preflight

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

const (
	trustRootPath     = "/etc/nexvox/deployment-trust/anchors.v1.json"
	approvalSchema    = "nexvox-deployment-approval-v1"
	anchorSchema      = "nexvox-deployment-trust-v1"
	approvalDomain    = "NEXVOX-DEPLOYMENT-APPROVAL-V1\x00"
	maxCandidateBytes = 64 * 1024
	maxApprovalBytes  = 4096
	maxAnchorBytes    = 4096
	maxAnchorKeys     = 8
	maxApprovalAgeSec = 7 * 24 * 60 * 60
	approvalBudget    = 2 * time.Second
)

var (
	// ErrDeploymentVerification is deliberately generic; inputs and paths are not public.
	// ErrDeploymentVerification 刻意保持通用，不公开输入及路径。
	ErrDeploymentVerification = errors.New("deployment artifact verification failed")
)

type deploymentSigningKey struct {
	ID  string `json:"id"`
	Hex string `json:"ed25519_hex"`
}

type deploymentAnchor struct {
	Schema      string                 `json:"schema"`
	Environment string                 `json:"environment"`
	Epoch       uint64                 `json:"epoch"`
	MinSequence uint64                 `json:"min_sequence"`
	Keys        []deploymentSigningKey `json:"keys"`
}

type detachedDeploymentApproval struct {
	Schema          string  `json:"schema"`
	Product         string  `json:"product"`
	Environment     string  `json:"environment"`
	Profile         Profile `json:"profile"`
	Subject         string  `json:"review_subject"`
	KeyID           string  `json:"key_id"`
	Epoch           uint64  `json:"epoch"`
	Sequence        uint64  `json:"sequence"`
	Issued          int64   `json:"issued_unix"`
	Expires         int64   `json:"expires_unix"`
	CandidateSHA256 string  `json:"candidate_sha256"`
}

type deploymentFile struct {
	bytes       []byte
	device, ino uint64
}

type deploymentReader func(context.Context, string, int, bool) (deploymentFile, error)

// VerifyDeploymentArtifact checks exact bytes against the fixed independently managed trust anchor.
// VerifyDeploymentArtifact 对照固定且独立管理的信任锚点核验确切字节。
// Success does not parse the candidate, return approval objects, or initialize providers.
// 成功不代表解析候选配置，不返回审批对象，也不初始化提供方。
func VerifyDeploymentArtifact(ctx context.Context, candidate, approval, signature string) error {
	if !verifyDeploymentPaths(ctx, systemDeploymentReader, candidate, approval, signature, time.Now) {
		return ErrDeploymentVerification
	}
	return nil
}

func verifyDeploymentPaths(ctx context.Context, read deploymentReader, candidate, approval, signature string, clock func() time.Time) bool {
	_, ok := readReviewedDeployment(ctx, read, candidate, approval, signature, clock)
	return ok
}

// reviewedDeployment retains the exact authenticated snapshot and no file paths.
// reviewedDeployment 保留已认证的确切字节快照，不保留文件路径。
type reviewedDeployment struct {
	candidate []byte
	scope     detachedDeploymentApproval
}

func readReviewedDeployment(ctx context.Context, read deploymentReader, candidate, approval, signature string, clock func() time.Time) (reviewedDeployment, bool) {
	if ctx == nil || clock == nil || read == nil || candidate == approval || candidate == signature || approval == signature {
		return reviewedDeployment{}, false
	}
	ctx, cancel := context.WithTimeout(ctx, approvalBudget)
	defer cancel()
	started := clock()
	requests := []struct {
		path string
		max  int
	}{
		{trustRootPath, maxAnchorBytes},
		{approval, maxApprovalBytes},
		{signature, ed25519.SignatureSize},
		{candidate, maxCandidateBytes},
	}
	var files [4]deploymentFile
	var reviewed detachedDeploymentApproval
	var checked time.Time
	for i, input := range requests {
		if !deploymentLookupCurrent(ctx) {
			return reviewedDeployment{}, false
		}
		f, err := read(ctx, input.path, input.max, i == 0)
		if err != nil || len(f.bytes) == 0 || len(f.bytes) > input.max {
			return reviewedDeployment{}, false
		}
		for _, prior := range files[:i] {
			if prior.device == f.device && prior.ino == f.ino {
				return reviewedDeployment{}, false
			}
		}
		files[i] = f
		if i == 2 {
			checked = clock()
			var valid bool
			reviewed, valid = verifyDetachedDeployment(files[0].bytes, files[1].bytes, files[2].bytes, checked)
			if !valid || started.IsZero() || checked.UTC().Before(started.UTC()) {
				return reviewedDeployment{}, false
			}
		}
	}
	candidateBytes := bytes.Clone(files[3].bytes)
	sum := sha256.Sum256(candidateBytes)
	released := clock()
	if reviewed.CandidateSHA256 != hex.EncodeToString(sum[:]) || released.UTC().Before(checked.UTC()) ||
		released.Unix() >= reviewed.Expires || !deploymentLookupCurrent(ctx) {
		return reviewedDeployment{}, false
	}
	return reviewedDeployment{candidate: candidateBytes, scope: reviewed}, true
}

func verifyDetachedDeployment(anchorRaw, approvalRaw, signature []byte, now time.Time) (detachedDeploymentApproval, bool) {
	if len(anchorRaw) > maxAnchorBytes || len(approvalRaw) > maxApprovalBytes || len(signature) != ed25519.SignatureSize {
		return detachedDeploymentApproval{}, false
	}
	var anchor deploymentAnchor
	var approval detachedDeploymentApproval
	if !canonicalDeploymentJSON(anchorRaw, &anchor) || !canonicalDeploymentJSON(approvalRaw, &approval) ||
		anchor.Schema != anchorSchema || !deploymentLabel(anchor.Environment) || anchor.Epoch == 0 || anchor.MinSequence == 0 ||
		len(anchor.Keys) == 0 || len(anchor.Keys) > maxAnchorKeys || approval.Schema != approvalSchema ||
		approval.Product != "nexvox" || approval.Environment != anchor.Environment ||
		(approval.Profile != Standalone && approval.Profile != GameLift) || !deploymentLabel(approval.Subject) ||
		!deploymentLabel(approval.KeyID) || approval.Epoch != anchor.Epoch || approval.Sequence < anchor.MinSequence ||
		approval.Issued <= 0 || approval.Expires <= approval.Issued || approval.Expires-approval.Issued > maxApprovalAgeSec ||
		now.Unix() < approval.Issued || now.Unix() >= approval.Expires {
		return detachedDeploymentApproval{}, false
	}
	seen := make(map[string]bool, len(anchor.Keys))
	var public ed25519.PublicKey
	for _, key := range anchor.Keys {
		raw, err := hex.DecodeString(key.Hex)
		if !deploymentLabel(key.ID) || seen[key.ID] || len(key.Hex) != 2*ed25519.PublicKeySize ||
			err != nil || hex.EncodeToString(raw) != key.Hex {
			return detachedDeploymentApproval{}, false
		}
		seen[key.ID] = true
		if key.ID == approval.KeyID {
			public = ed25519.PublicKey(raw)
		}
	}
	claimedDigest, err := hex.DecodeString(approval.CandidateSHA256)
	valid := err == nil && len(claimedDigest) == sha256.Size && approval.CandidateSHA256 == hex.EncodeToString(claimedDigest) &&
		len(public) == ed25519.PublicKeySize && ed25519.Verify(public, append([]byte(approvalDomain), approvalRaw...), signature)
	return approval, valid
}

// Exact encoding is a small deterministic schema, not generalized JSON normalization.
// 确切编码采用小型确定性结构，不提供通用 JSON 规范化。
func canonicalDeploymentJSON(raw []byte, target any) bool {
	if err := json.Unmarshal(raw, target); err != nil {
		return false
	}
	canonical, err := json.Marshal(target)
	return err == nil && bytes.Equal(raw, canonical)
}

func deploymentLabel(value string) bool {
	if len(value) == 0 || len(value) > 64 {
		return false
	}
	for i := range len(value) {
		b := value[i]
		if !(b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '-' || b == '_' || b == '.') {
			return false
		}
	}
	return true
}

func deploymentLookupCurrent(ctx context.Context) bool {
	at, bounded := ctx.Deadline()
	return bounded && ctx.Err() == nil && time.Now().Before(at)
}
