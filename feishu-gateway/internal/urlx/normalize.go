package urlx

import (
	"errors"
	"net/url"
	"strings"
)

// ErrNotHTTP 表示输入不是 http/https URL。
var ErrNotHTTP = errors.New("urlx: scheme must be http or https")

// trackingExact 是精确匹配的追踪参数黑名单(小写)。
// 见设计文档 §2.4: spm / from / share_token / fbclid / gclid。
var trackingExact = map[string]struct{}{
	"spm":         {},
	"from":        {},
	"share_token": {},
	"fbclid":      {},
	"gclid":       {},
}

// trackingPrefix 是前缀匹配的追踪参数黑名单(小写)。utm_* 系列。
var trackingPrefix = []string{"utm_"}

// isTrackingParam 判断一个 query key 是否属于追踪参数(应被剔除)。
func isTrackingParam(k string) bool {
	lk := strings.ToLower(k)
	if _, ok := trackingExact[lk]; ok {
		return true
	}
	for _, p := range trackingPrefix {
		if strings.HasPrefix(lk, p) {
			return true
		}
	}
	return false
}

// Normalize 按设计文档 §2.4 的顺序对 URL 做归一化:
//  1. scheme/host 统一小写; 去除默认端口(http=80, https=443)。
//  2. 去除锚点 #fragment。
//  3. 剔除已知追踪参数(utm_* / spm / from / share_token / fbclid / gclid)。
//  4. 剩余 query 参数按 key 字母序重新排序后拼接。
//  5. 去除末尾多余的 "/"(根路径与空路径折叠为无尾斜杠形式, 便于去重一致)。
//
// 已知限制(设计文档 §2.4 / §5): 不做短链接展开, 留给 Python Fetcher 跟随 3xx 自然覆盖。
func Normalize(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", ErrNotHTTP
	}

	// 1) scheme/host 小写 + 去默认端口(http=80, https=443)
	u.Scheme = strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	switch {
	case port == "":
		u.Host = host
	case (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443"):
		u.Host = host // 去默认端口
	default:
		u.Host = host + ":" + port
	}

	// 2) 去锚点
	u.Fragment = ""

	// 3) + 4) 剔除追踪参数; url.Values.Encode() 自带按 key 字母序排序。
	q := u.Query()
	for k := range q {
		if isTrackingParam(k) {
			q.Del(k)
		}
	}
	u.RawQuery = q.Encode()

	// 5) 去末尾多余 "/"; 根路径 "/" 与空路径 "" 都折叠为 ""(无尾斜杠),
	//    使 https://example.com 与 https://example.com/ 归一化为同一字符串, 利于去重。
	if u.Path != "" && u.Path != "/" {
		u.Path = strings.TrimRight(u.Path, "/")
	} else {
		u.Path = ""
	}

	return u.String(), nil
}
