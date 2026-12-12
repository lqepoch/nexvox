package devhost

import (
	"encoding/json/jsontext"
	"strconv"
	"testing"

	appPublication "github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

func TestFormalTextByteLimitConfigurationAndBoundaries(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int
		err  error
	}{
		{"", 0, nil}, {"1", 1, nil}, {"32", 32, nil},
		{strconv.Itoa(appPublication.MaxBytes), appPublication.MaxBytes, nil},
		{"null", 0, errFixture}, {"0", 0, errFixture}, {"-1", 0, errFixture},
		{"32.5", 0, errFixture}, {"1e2", 0, errFixture}, {`"32"`, 0, errFixture},
		{"{}", 0, errFixture}, {"true", 0, errFixture}, {strconv.Itoa(appPublication.MaxBytes + 1), 0, errFixture},
	} {
		if got, err := loadTextByteLimit(jsontext.Value(tc.raw)); got != tc.want || err != tc.err {
			t.Fatalf("text byte limit got (%d,%v) want (%d,%v)", got, err, tc.want, tc.err)
		}
	}
	f := fixture{maxTextBytes: 3}
	for _, tc := range []struct {
		body string
		err  error
	}{
		{"ab", nil}, {"abc", nil}, {"abcd", authorization.ErrDenied},
		{"界", nil}, {"界a", authorization.ErrDenied},
		{"é", nil}, {"e\u0301", nil}, {"e\u0301a", authorization.ErrDenied},
	} {
		if err := f.checkContent(t.Context(), tc.body); err != tc.err {
			t.Fatal("byte cap counted a representation other than original UTF-8")
		}
	}
}
