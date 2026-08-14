// Package urlx — 从飞书消息文本提取 URL, 并对 URL 做归一化。
package urlx

import (
	"regexp"
	"strings"
)

var (
	// markdownLinkRe 匹配 [label](https://...) 形式
	markdownLinkRe = regexp.MustCompile(`\[[^\]]*\]\((https?://[^)\s]+)\)`)
	// plainURLRe 匹配纯文本中的 http(s) URL
	plainURLRe = regexp.MustCompile(`https?://[^\s<>"'` + "`" + `]+`)
	// trailingPunct 需要从 URL 尾部剔除的成对/标点字符
	trailingPunct = ".,;:!?)]}>"
)

// Extract 从消息文本中提取第一个 URL(优先识别 markdown 链接)。
// 返回是否找到; 未找到时返回空串与 false。
func Extract(text string) (string, bool) {
	if m := markdownLinkRe.FindStringSubmatch(text); m != nil {
		return strings.TrimRight(m[1], trailingPunct), true
	}
	if loc := plainURLRe.FindStringIndex(text); loc != nil {
		return strings.TrimRight(text[loc[0]:loc[1]], trailingPunct), true
	}
	return "", false
}
