package urlx

import "testing"

func TestExtract(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "single_url",
			in:   "看看这个 https://example.com/post/123 很有意思",
			want: []string{"https://example.com/post/123"},
		},
		{
			name: "multiple_urls",
			in:   "https://a.com/1 和 https://b.com/2 都不错",
			want: []string{"https://a.com/1", "https://b.com/2"},
		},
		{
			name: "trailing_punctuation_stripped",
			in:   "见 https://example.com/a.",
			want: []string{"https://example.com/a"},
		},
		{
			name: "duplicate_url_deduped",
			in:   "https://example.com/x 再发一次 https://example.com/x",
			want: []string{"https://example.com/x"},
		},
		{
			name: "no_url",
			in:   "今天天气不错, 没有 URL",
			want: nil,
		},
		{
			name: "url_in_parens",
			in:   "链接(https://example.com/p)在括号里",
			want: []string{"https://example.com/p"},
		},
		{
			name: "http_scheme",
			in:   "老站 http://old.example.org/page",
			want: []string{"http://old.example.org/page"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Extract(c.in)
			if len(got) != len(c.want) {
				t.Fatalf("Extract len = %d (%v), want %d (%v)", len(got), got, len(c.want), c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Errorf("Extract[%d] = %q, want %q", i, got[i], c.want[i])
				}
			}
		})
	}
}

func TestNormalize(t *testing.T) {
	cases := []struct {
		name    string
		in      string
		want    string
		wantErr bool
	}{
		{
			name: "lowercase_scheme_host",
			in:   "HTTPS://Example.COM/Path",
			want: "https://example.com/Path",
		},
		{
			name: "strip_default_port_https",
			in:   "https://example.com:443/a",
			want: "https://example.com/a",
		},
		{
			name: "strip_default_port_http",
			in:   "http://example.com:80/a",
			want: "http://example.com/a",
		},
		{
			name: "keep_nondefault_port",
			in:   "http://example.com:8080/a",
			want: "http://example.com:8080/a",
		},
		{
			name: "remove_fragment",
			in:   "https://example.com/a#section",
			want: "https://example.com/a",
		},
		{
			name: "strip_utm_params",
			in:   "https://example.com/a?utm_source=x&utm_medium=y",
			want: "https://example.com/a",
		},
		{
			name: "strip_spm_from_fbclid",
			in:   "https://example.com/a?spm=1001&from=share&fbclid=abc",
			want: "https://example.com/a",
		},
		{
			name: "keep_useful_params",
			in:   "https://example.com/a?id=42&lang=zh",
			want: "https://example.com/a?id=42&lang=zh",
		},
		{
			name: "sort_query_by_key",
			in:   "https://example.com/a?b=2&a=1&c=3",
			want: "https://example.com/a?a=1&b=2&c=3",
		},
		{
			name: "strip_tracking_keep_rest_sorted",
			in:   "https://example.com/a?utm_source=x&b=2&a=1",
			want: "https://example.com/a?a=1&b=2",
		},
		{
			name: "trailing_slash_stripped",
			in:   "https://example.com/a/b/",
			want: "https://example.com/a/b",
		},
		{
			name: "root_collapses_no_trailing_slash",
			in:   "https://example.com/",
			want: "https://example.com",
		},
		{
			name: "empty_path_equivalent_to_root",
			in:   "https://example.com",
			want: "https://example.com",
		},
		{
			name: "idempotent",
			in:   "https://example.com/a/b/",
			want: "https://example.com/a/b",
		},
		{
			name: "non_http_scheme_rejected",
			in:   "ftp://example.com/a",
			wantErr: true,
		},
		{
			name: "share_token_stripped",
			in:   "https://example.com/a?share_token=xyz&id=1",
			want: "https://example.com/a?id=1",
		},
		{
			name: "gclid_stripped",
			in:   "https://example.com/a?gclid=abc",
			want: "https://example.com/a",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := Normalize(c.in)
			if c.wantErr {
				if err == nil {
					t.Fatalf("Normalize(%q) want error, got nil (result=%q)", c.in, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("Normalize(%q) unexpected err: %v", c.in, err)
			}
			if got != c.want {
				t.Errorf("Normalize(%q) = %q, want %q", c.in, got, c.want)
			}
		})
	}
}

// TestNormalizeIdempotent 验证归一化结果再次归一化保持不变(幂等性)。
func TestNormalizeIdempotent(t *testing.T) {
	in := "HTTPS://Example.COM:443/a/b/?utm_source=x&z=9&a=1#frag"
	once, err := Normalize(in)
	if err != nil {
		t.Fatalf("first normalize: %v", err)
	}
	twice, err := Normalize(once)
	if err != nil {
		t.Fatalf("second normalize: %v", err)
	}
	if once != twice {
		t.Errorf("not idempotent: once=%q twice=%q", once, twice)
	}
}
