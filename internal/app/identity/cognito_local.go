package identity

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

// LocalCognitoKeys supplies the already-owned emulator's keys for one configured issuer.
// LocalCognitoKeys 为一个已配置的签发方提供自有模拟器的签名公钥。
type LocalCognitoKeys interface {
	CognitoJWKS(context.Context, string) ([]byte, error)
}

// StartCognitoLocal reuses the normal verifier, resolver and refresh lifecycle with a trusted local key source.
// StartCognitoLocal 使用可信的本地公钥来源，复用常规验证器、解析器及刷新生命周期。
func StartCognitoLocal(parent context.Context, cfg Config, source LocalCognitoKeys) (*Authenticator, error) {
	if parent == nil || source == nil || !configValid(cfg) {
		return nil, ErrInvalidConfig
	}
	v, err := cognito.New(cfg.Cognito)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	return start(parent, cfg, v, func(context.Context) (refreshPort, error) {
		return localCognitoLoader{source: source, issuer: cfg.Cognito.Issuer, verifier: v}, nil
	}, time.Now, realCognitoTicks)
}

type localCognitoLoader struct {
	source   LocalCognitoKeys
	issuer   string
	verifier *cognito.Verifier
}

func (l localCognitoLoader) Refresh(ctx context.Context) error {
	now := time.Now()
	keys, err := l.source.CognitoJWKS(ctx, l.issuer)
	if err != nil || ctx.Err() != nil {
		return ErrUnavailable
	}
	return l.verifier.ReplaceJWKS(keys, now)
}

func realCognitoTicks(interval time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(interval)
	return t.C, t.Stop
}
