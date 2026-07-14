package feishu

import (
	"reflect"
	"testing"
)

func TestExtractURLs(t *testing.T) {
	cases := []struct {
		name string
		text string
		want []string
	}{
		{"single", "see https://example.com/a now", []string{"https://example.com/a"}},
		{"trailing punctuation", "read https://example.com/x.", []string{"https://example.com/x"}},
		{"trailing paren", "(https://example.com/x)", []string{"https://example.com/x"}},
		{"multiple + dedup", "https://a.com https://a.com https://b.com", []string{"https://a.com", "https://b.com"}},
		{"none", "no links here", []string{}},
		{"markdown link", "check [site](https://x.com/y) end", []string{"https://x.com/y"}},
		{"chinese context", "推荐这篇 https://blog.example.com/文章 很好", []string{"https://blog.example.com/文章"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ExtractURLs(c.text)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("ExtractURLs(%q) = %v, want %v", c.text, got, c.want)
			}
		})
	}
}
