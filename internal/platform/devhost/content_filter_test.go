package devhost

import (
	"encoding/json/jsontext"
	"strings"
	"testing"

	"github.com/lqepoch/nexvox/internal/service/authorization"
)

func TestOptionalContentFilterBoundsAndLiteralSemantics(t *testing.T) {
	if got, err := loadContentFilter(nil); got != nil || err != nil {
		t.Fatal("missing config changed defaults")
	}
	for _, bad := range []string{`null`, `[]`, `{}`, `[""]`, `[" "]`, `["repeat","repeat"]`, `[3]`,
		`["` + strings.Repeat("x", 129) + `"]`, `[` + strings.Repeat(`"a",`, 32) + `"b"]`} {
		if got, err := loadContentFilter(jsontext.Value(bad)); got != nil || err != errFixture {
			t.Fatal("invalid matcher config passed")
		}
	}
	filter, err := loadContentFilter(jsontext.Value(`["sample","测试","a.b"]`))
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"has sample here", "试测试左侧", "literal a.b"} {
		if filter.check(t.Context(), body) != authorization.ErrDenied {
			t.Fatal("exact term admitted")
		}
	}
	for _, body := range []string{"SAMPLE", "any axb", "allowed"} {
		if filter.check(t.Context(), body) != nil {
			t.Fatal("unconfigured variant incorrectly rejected")
		}
	}
}
