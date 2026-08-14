// Package urlx — URL 归一化。
//
// 归一化规则: 补齐/统一协议、域名小写、去除默认端口、去除片段、
// 去除常见跟踪参数(utm_*、spm、fbclid 等, 重编码后按键排序)、规范化路径末尾斜杠。
// 产出用于去重与存储的 canonical URL。
package urlx

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Normalize 将用户输入(raw)归一化为 canonical URL。
func Normalize(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("urlx: empty url")
	}
	// 补齐协议, 默认 https
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}

	u, err := url.Parse(s)
	if err != nil {
		return "", fmt.Errorf("urlx: parse url: %w", err)
	}
	if u.Host == "" {
		return "", errors.New("urlx: url has no host")
	}

	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	u.Host = stripDefaultPort(u.Host, u.Scheme)
	u.Fragment = ""

	// 去除跟踪参数; 重编码会自动按键排序, 便于去重
	q := u.Query()
	for k := range q {
		if isTrackingParam(k) {
			q.Del(k)
		}
	}
	u.RawQuery = q.Encode()

	// 规范化路径: 去除末尾斜杠(根路径除外)
	if u.Path != "" && u.Path != "/" {
		u.Path = strings.TrimRight(u.Path, "/")
	}

	return u.String(), nil
}

// stripDefaultPort 去除与协议匹配的默认端口。
func stripDefaultPort(host, scheme string) string {
	if scheme == "https" {
		return strings.TrimSuffix(host, ":443")
	}
	if scheme == "http" {
		return strings.TrimSuffix(host, ":80")
	}
	return host
}

// isTrackingParam 判断查询参数是否为常见跟踪参数。
func isTrackingParam(key string) bool {
	k := strings.ToLower(key)
	if strings.HasPrefix(k, "utm_") {
		return true
	}
	switch k {
	case "spm", "ref", "fbclid", "gclid", "share_token", "from", "source", "scm":
		return true
	}
	return false
}
