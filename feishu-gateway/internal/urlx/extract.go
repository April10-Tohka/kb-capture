// Package urlx — URL 提取与归一化(纯函数, 无外部依赖)。
// 见 docs/feishu_rag_gateway_design.md §2.4。
package urlx

import (
	"regexp"
	"strings"
)

// urlPattern 匹配 http/https 链接, 终止于空白或常见引号/括号, 避免把句末标点吞进 URL。
var urlPattern = regexp.MustCompile(`https?://[^\s"'<>\)\]]+`)

// Extract 从文本中抽取所有 http/https 链接, 去除尾部常见标点并按出现顺序去重。
// 一条消息可能包含多个 URL, 调用方对每个 URL 各自走归一化 + 判重 + 入队。
func Extract(text string) []string {
	raw := urlPattern.FindAllString(text, -1)
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, u := range raw {
		// 句末标点(中文句号。不在内, 因正则已排除非 ASCII 之外的范围; 此处处理 ASCII 标点)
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
