package preflight

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/pem"
)

// ReadGatewayTLSFiles reads reviewed public material and one strictly owner-only private key.
// ReadGatewayTLSFiles 读取已审阅的公开材料以及仅所有者可访问的私钥。
func ReadGatewayTLSFiles(ctx context.Context, plan GatewayIngress, certificate, privateKey, edgeCA string) (tls.Certificate, []byte, error) {
	if ctx == nil || certificate == privateKey || certificate == edgeCA || privateKey == edgeCA {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	bounded, cancel := context.WithTimeout(ctx, approvalBudget)
	defer cancel()
	leaf, err := systemDeploymentReader(bounded, certificate, maxCandidateBytes, false)
	if err != nil {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	ca, err := systemDeploymentReader(bounded, edgeCA, maxCandidateBytes, false)
	if err != nil || (leaf.device == ca.device && leaf.ino == ca.ino) {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	leafDER, _ := pem.Decode(leaf.bytes)
	edgeDER, remaining := pem.Decode(ca.bytes)
	if leafDER == nil || leafDER.Type != "CERTIFICATE" || edgeDER == nil || edgeDER.Type != "CERTIFICATE" ||
		len(bytes.TrimSpace(remaining)) != 0 || sha256.Sum256(leafDER.Bytes) != plan.LeafSHA256 || sha256.Sum256(edgeDER.Bytes) != plan.ClientCASHA256 {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	key, err := systemGatewayKeyReader(bounded, privateKey, maxCandidateBytes)
	if err != nil {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	defer clear(key.bytes)
	if (key.device == leaf.device && key.ino == leaf.ino) || (key.device == ca.device && key.ino == ca.ino) {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	pair, err := tls.X509KeyPair(leaf.bytes, key.bytes)
	if err != nil || bounded.Err() != nil {
		return tls.Certificate{}, nil, ErrDeploymentVerification
	}
	return pair, bytes.Clone(edgeDER.Bytes), nil
}
