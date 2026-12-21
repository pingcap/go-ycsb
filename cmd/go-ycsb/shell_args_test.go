// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import "testing"

func TestShellQuotedValues(t *testing.T) {
	for _, op := range []string{"insert", "update"} {
		args, err := splitShellArgs(op + "  hello.txt\t" + `field0="hello world!" field1="a=\"b\"" field2= field3=it's`)
		if err != nil || len(args) != 6 {
			t.Fatalf("args = %q, err = %v", args, err)
		}
		values, err := parseShellValues(args[2:])
		if err != nil {
			t.Fatal(err)
		}
		for k, want := range map[string]string{"field0": "hello world!", "field1": `a="b"`, "field2": "", "field3": "it's"} {
			if got, ok := values[k]; !ok || string(got) != want {
				t.Errorf("%s: got %q, want %q", k, got, want)
			}
		}
	}
}

func TestShellInvalidValues(t *testing.T) {
	for _, line := range []string{`insert k f="unfinished`, `update k f="a"b`} {
		if _, err := splitShellArgs(line); err == nil {
			t.Errorf("accepted %q", line)
		}
	}
	for _, arg := range []string{"missing", "=value"} {
		if _, err := parseShellValues([]string{"valid=1", arg}); err == nil {
			t.Errorf("accepted %q", arg)
		}
	}
}
