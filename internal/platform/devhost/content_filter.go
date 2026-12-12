package devhost

import (
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"strings"
	"unicode/utf8"

	appPublication "github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

const maxSensitiveTerms = 32
const maxSensitiveTermBytes = 128

// contentFilter is an immutable local literal matcher, not a general moderation engine.
// contentFilter 是不可变的本地字面匹配器，不是通用治理引擎。
type contentFilter []string

func loadContentFilter(raw jsontext.Value) (contentFilter, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var terms []string
	if json.Unmarshal(raw, &terms) != nil || len(terms) == 0 || len(terms) > maxSensitiveTerms {
		return nil, errFixture
	}
	seen := make(map[string]struct{}, len(terms))
	for _, term := range terms {
		if len(term) > maxSensitiveTermBytes || !utf8.ValidString(term) || strings.TrimSpace(term) == "" {
			return nil, errFixture
		}
		if _, exists := seen[term]; exists {
			return nil, errFixture
		}
		seen[term] = struct{}{}
	}
	return contentFilter(terms), nil
}

func (f contentFilter) check(ctx context.Context, body string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, term := range f {
		if strings.Contains(body, term) {
			return authorization.ErrDenied
		}
	}
	return ctx.Err()
}

// loadTextByteLimit leaves the existing limit unchanged unless explicitly narrowed.
// loadTextByteLimit 仅在显式配置时收紧现有上限。
func loadTextByteLimit(raw jsontext.Value) (int, error) {
	if len(raw) == 0 {
		return 0, nil
	}
	var limit int
	if json.Unmarshal(raw, &limit) != nil || limit < 1 || limit > appPublication.MaxBytes {
		return 0, errFixture
	}
	return limit, nil
}

// checkContent counts original UTF-8 body bytes, without normalization or diagnostics.
// checkContent 按原始 UTF-8 正文计字节，不进行归一化或诊断输出。
func (f fixture) checkContent(ctx context.Context, body string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.maxTextBytes > 0 && len(body) > f.maxTextBytes {
		return authorization.ErrDenied
	}
	return f.contentFilter.check(ctx, body)
}

func (f fixture) legacyContentCheck() func(context.Context, string) error {
	if f.maxTextBytes == 0 && len(f.contentFilter) == 0 {
		return nil
	}
	return f.checkContent
}
