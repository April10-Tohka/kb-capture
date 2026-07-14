// Package validate — 入队前的 URL 参数校验。
package validate

import (
	"fmt"
	"net/url"
	"strings"
)

// maxURLLen 防护超长/畸形输入。
const maxURLLen = 2048

// ValidateURL 校验并归一化一条待抓取的 URL。
// 规则: 非空、长度受限、scheme 必须是 http/https、host 非空。
// 返回去除首尾空白后的 URL, 非法则返回 error。
func ValidateURL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", fmt.Errorf("empty url")
	}
	if len(s) > maxURLLen {
		return "", fmt.Errorf("url too long (%d > %d)", len(s), maxURLLen)
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", fmt.Errorf("parse url: %w", err)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		// 允许的 scheme
	default:
		return "", fmt.Errorf("unsupported scheme %q (only http/https)", u.Scheme)
	}
	if u.Host == "" {
		return "", fmt.Errorf("missing host")
	}
	return s, nil
}
