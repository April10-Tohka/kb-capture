package validate

import "testing"

func TestValidateURL(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		wantErr bool
		want    string
	}{
		{"normal https", "https://example.com/a/b?x=1", false, "https://example.com/a/b?x=1"},
		{"normal http", "http://example.com", false, "http://example.com"},
		{"with spaces trimmed", "  https://example.com  ", false, "https://example.com"},
		{"empty", "", true, ""},
		{"whitespace only", "   ", true, ""},
		{"ftp scheme rejected", "ftp://example.com", true, ""},
		{"javascript scheme rejected", "javascript:alert(1)", true, ""},
		{"no host", "https://", true, ""},
		{"garbage", "not a url", true, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := ValidateURL(c.raw)
			if c.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (url=%q)", c.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != c.want {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}
