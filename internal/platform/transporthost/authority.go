package transporthost

import (
	"net/http"
	"strings"
)

// MatchesDirectAuthority requires the exact bound Host and rejects forwarding headers.
// MatchesDirectAuthority 要求确切匹配已绑定的 Host，且拒绝转发头。
func MatchesDirectAuthority(r *http.Request, boundHost string) bool {
	if boundHost == "" || r.Host != boundHost {
		return false
	}
	for name := range r.Header {
		name = strings.ToLower(name)
		if name == "forwarded" || strings.HasPrefix(name, "x-forwarded-") {
			return false
		}
	}
	return true
}
