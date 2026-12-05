package main

import (
	"io"
	"os"
	"strings"
	"testing"
)

func TestAIBExecutableAndSubcommandModes(t *testing.T) {
	originalArgs, originalOut := os.Args, os.Stdout
	t.Cleanup(func() { os.Args, os.Stdout = originalArgs, originalOut })
	t.Setenv("AI_BUILDER_NODE_CONFIG", "")
	t.Setenv("AI_BUILDER_NODE_STATE", "")
	for _, args := range [][]string{{"aib", "--help"}, {"aib.exe", "--help"}, {"ai-builder-node", "aib", "--help"}} {
		read, write, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Args, os.Stdout = args, write
		err = run()
		write.Close()
		raw, readErr := io.ReadAll(read)
		read.Close()
		os.Stdout = originalOut
		if err != nil || readErr != nil || !strings.Contains(string(raw), "aib session send") {
			t.Fatal(args, err, readErr, string(raw))
		}
	}
}
