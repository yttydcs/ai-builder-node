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
		type output struct {
			raw []byte
			err error
		}
		done := make(chan output, 1)
		go func() {
			raw, err := io.ReadAll(read)
			done <- output{raw, err}
		}()
		os.Args, os.Stdout = args, write
		err = run()
		write.Close()
		out := <-done
		read.Close()
		os.Stdout = originalOut
		if err != nil || out.err != nil || !strings.Contains(string(out.raw), "aib session send") || !strings.Contains(string(out.raw), "aib workspace") {
			t.Fatal(args, err, out.err, string(out.raw))
		}
	}
}
