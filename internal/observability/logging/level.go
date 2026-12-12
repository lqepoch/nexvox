// Package logging emits bounded structured diagnostics, not compliance audit
// events or fatal bootstrap reporting.
// logging 包输出有界结构化诊断，不处理合规审计或致命启动报告。
package logging

import (
	"errors"
	"strings"
)

// Level controls how much diagnostic detail is included; it is not severity.
// Level 控制包含多少诊断细节，不表示严重程度。
type Level uint8

const (
	// Off disables all diagnostic output.
	// Off 禁用所有诊断输出。
	Off Level = iota + 1
	// Low includes essential lifecycle and health diagnostics.
	// Low 包含基本生命周期及健康状态诊断。
	Low
	// Medium adds ordinary request and work outcomes.
	// Medium 增加常规请求及工作结果。
	Medium
	// High adds operational decisions and transitions.
	// High 增加运维决策及状态变化。
	High
	// Full includes every registered, valid diagnostic emitted by instrumented code.
	// Full 包含已接入代码产生的所有已注册有效诊断。
	Full
	// DefaultLevel is the behavior of an omitted Config.Level.
	// DefaultLevel 是省略 Config.Level 时采用的级别。
	DefaultLevel = Low
)

// ErrLevel indicates an invalid diagnostic level without echoing its input.
// ErrLevel 表示诊断级别无效，不回显输入。
var ErrLevel = errors.New("invalid diagnostic verbosity")

// ParseLevel parses only canonical one-word labels, ignoring ASCII case.
// ParseLevel 仅解析规范单词标签，忽略 ASCII 大小写。
func ParseLevel(value string) (Level, error) {
	if len(value) < len("Off") || len(value) > len("Medium") {
		return 0, ErrLevel
	}
	for i := 0; i < len(value); i++ {
		if value[i] >= 128 {
			return 0, ErrLevel
		}
	}
	for level := Off; level <= Full; level++ {
		if strings.EqualFold(value, level.String()) {
			return level, nil
		}
	}
	return 0, ErrLevel
}

// String returns the canonical label or an empty string for an invalid level.
// String 返回规范标签；级别无效时返回空字符串。
func (l Level) String() string {
	switch l {
	case Off:
		return "Off"
	case Low:
		return "Low"
	case Medium:
		return "Medium"
	case High:
		return "High"
	case Full:
		return "Full"
	default:
		return ""
	}
}
