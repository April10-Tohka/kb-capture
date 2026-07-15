package feishu

import "strings"

// IsCommand 判断一条文本消息是否为"命令"：以 / 开头，或以"问："开头。
// 仅用于决定消息走 URL 摄取还是命令路由（命令由 Python 侧 feishu.commands 消费者解析执行）。
func IsCommand(text string) bool {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "/") {
		return true
	}
	// 中文习惯写法：问：/问:/问 （全角冒号、半角冒号或空格后接问题）
	// 注意：字符串下标返回 byte，中文需用 []rune 按字符比较
	r := []rune(t)
	if len(r) >= 2 && r[0] == '问' && (r[1] == '：' || r[1] == ':' || r[1] == ' ') {
		return true
	}
	return false
}

// ParseCommand 解析命令，返回 (cmd, args, ok)。
//
//	/ask 问题   -> ("ask", "问题", true)
//	问：问题    -> ("ask", "问题", true)
//	/help       -> ("help", "", true)
//	其他         -> ("", text, false)
//
// 注：当前 main 仅用 IsCommand 判定后把原始文本转发给 Python，
// Python 侧再做权威解析（单一解析来源，避免 Go/Python 漂移）。本函数保留供未来直接路由。
func ParseCommand(text string) (cmd string, args string, ok bool) {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "/") {
		rest := strings.TrimPrefix(t, "/")
		fields := strings.SplitN(rest, " ", 2)
		c := strings.ToLower(fields[0])
		a := ""
		if len(fields) > 1 {
			a = strings.TrimSpace(fields[1])
		}
		return c, a, true
	}
	r := []rune(t)
	if len(r) >= 2 && r[0] == '问' && (r[1] == '：' || r[1] == ':' || r[1] == ' ') {
		return "ask", strings.TrimSpace(string(r[2:])), true
	}
	return "", t, false
}
