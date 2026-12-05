package platform

import (
	"testing"
	"unicode/utf8"
)

func TestNativeTextFitsUTF8ByteBudget(t *testing.T) {
	for _, test := range []struct {
		input  string
		budget int
		want   string
	}{
		{"short", 5, "short"}, {"short", 9, "short"}, {"abcdef", 4, "a…"}, {"abcdef", 3, "…"},
		{"abcdef", 2, "ab"}, {"abcdef", 1, "a"}, {"abcdef", 0, ""}, {"abcdef", -1, ""},
		{"短文", 6, "短文"}, {"短文", 5, "…"}, {"短文", 2, ""}, {"abc中文", 7, "abc…"},
		{"🙂x", 5, "🙂x"}, {"🙂x", 4, "…"}, {string([]byte{0xff}), 3, "�"}, {string([]byte{0xff}), 1, ""},
	} {
		got := shortText(test.input, test.budget)
		if got != test.want || !utf8.ValidString(got) || len(got) > max(0, test.budget) {
			t.Fatalf("byte budget %d: got %q (bytes %d), want %q", test.budget, got, len(got), test.want)
		}
	}
}
