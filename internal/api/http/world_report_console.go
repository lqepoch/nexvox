package httpapi

import (
	_ "embed"
	"net/http"
)

//go:embed world_report_console.html
var reportConsolePage []byte

//go:embed world_report_console.js
var reportConsoleScript []byte

// WorldReportConsole serves static local tools; evidence and decisions always use the authenticated API.
// WorldReportConsole 提供本地静态工具；证据及处置必须使用已认证接口。
func WorldReportConsole() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
		if r.URL.EscapedPath() != r.URL.Path || r.URL.RawQuery != "" || r.URL.ForceQuery {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case WorldReportControlPath + "/console":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(reportConsolePage)
		case WorldReportControlPath + "/console.js":
			w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
			_, _ = w.Write(reportConsoleScript)
		default:
			http.NotFound(w, r)
		}
	})
}
