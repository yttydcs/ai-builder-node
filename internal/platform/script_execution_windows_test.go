package platform

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestScriptProcessEnvWindowsCaches(t *testing.T) {
	private := t.TempDir()
	r := &Runtime{}
	for _, override := range []string{"", t.TempDir()} {
		env, err := r.scriptProcessEnv(scriptLaunch{Env: map[string]string{"GoCache": override}}, "", private)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"LOCALAPPDATA", "APPDATA", "GOCACHE", "GOPATH", "GOMODCACHE"} {
			want := filepath.Join(private, "cache", key)
			if key == "GOCACHE" && override != "" {
				want = override
			}
			if !slices.Contains(env, key+"="+want) {
				t.Fatalf("missing %s=%s", key, want)
			}
			if info, err := os.Stat(want); err != nil || !info.IsDir() {
				t.Fatalf("missing directory %s: %v", want, err)
			}
		}
	}
}
