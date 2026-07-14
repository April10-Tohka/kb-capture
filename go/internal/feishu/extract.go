package feishu

import (
	"regexp"
	"strings"
)

// urlPattern 匹配 http/https 链接, 终止于空白或常见引号/括号, 避免把句末标点吞进 URL。
var urlPattern = regexp.MustCompile(`https?://[^\s"'<>\)\]]+`)

// ExtractURLs 从文本抽取 http/https 链接, 去重并去除尾部常见标点。
// 多链接场景(后续 Phase 3 可逐条入队)已通过切片返回, 不限于首条。
func ExtractURLs(text string) []string {
	raw := urlPattern.FindAllString(text, -1)
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, u := range raw {
		u = strings.TrimRight(u, `.,;:!?)"'`)
		if u == "" {
			continue
		}
		if _, ok := seen[u]; ok {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	return out
}
