package ingest

import "testing"

func TestHashURLDeterministic(t *testing.T) {
	a := hashURL("https://example.com/a")
	b := hashURL("https://example.com/a")
	if a != b {
		t.Fatalf("hash not deterministic: %q vs %q", a, b)
	}
	if hashURL("https://example.com/a") == hashURL("https://example.com/b") {
		t.Fatal("different urls hashed to same value")
	}
	if len(a) != 64 {
		t.Fatalf("sha256 hex should be 64 chars, got %d", len(a))
	}
}

func TestDeriveSource(t *testing.T) {
	cases := map[string]string{
		"https://mp.weixin.qq.com/s/abc": "wechat",
		"https://weixin.qq.com/x":       "wechat",
		"https://twitter.com/foo":       "x",
		"https://x.com/foo":             "x",
		"https://www.zhihu.com/q/1":     "zhihu",
		"https://example.com/post":      "web",
	}
	for url, want := range cases {
		if got := deriveSource(url); got != want {
			t.Fatalf("deriveSource(%q)=%q, want %q", url, got, want)
		}
	}
}
