//go:build chaos

package failpoint

import "testing"

func TestParse(t *testing.T) {
	m, err := Parse("a=0.5, b=1")
	if err != nil || m["a"] != 0.5 || m["b"] != 1 {
		t.Fatalf("got %v %v", m, err)
	}
	for _, bad := range []string{"a", "a=2", "=0.1", "a=x"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) should fail", bad)
		}
	}
}
