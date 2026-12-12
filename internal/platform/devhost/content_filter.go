package devhost

import (
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"strings"
	"unicode/utf8"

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

func (f fixture) legacyContentCheck() func(context.Context, string) error {
	if len(f.contentFilter) == 0 {
		return nil
	}
	return f.contentFilter.check
}
