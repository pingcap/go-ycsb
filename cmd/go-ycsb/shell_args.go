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

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// Only interpret quotes at the start of a field value. Unquoted paths,
// apostrophes and embedded quotes in JSON retain their original bytes.
func splitShellArgs(line string) ([]string, error) {
	var args []string
	for line = strings.TrimSpace(line); len(line) > 0; line = strings.TrimLeftFunc(line, unicode.IsSpace) {
		end := strings.IndexFunc(line, unicode.IsSpace)
		if end < 0 {
			end = len(line)
		}
		if field, value, ok := strings.Cut(line[:end], "="); ok && strings.HasPrefix(value, "\"") {
			rest := line[len(field)+1:]
			quoted, err := strconv.QuotedPrefix(rest)
			if err != nil {
				return nil, fmt.Errorf("invalid quoted value for %s", field)
			}
			value, err = strconv.Unquote(quoted)
			if err != nil {
				return nil, err
			}
			line = rest[len(quoted):]
			if len(line) > 0 && strings.IndexFunc(line, unicode.IsSpace) != 0 {
				return nil, fmt.Errorf("expected whitespace after quoted value for %s", field)
			}
			args = append(args, field+"="+value)
		} else {
			args = append(args, line[:end])
			line = line[end:]
		}
	}
	return args, nil
}

func parseShellValues(args []string) (map[string][]byte, error) {
	values := make(map[string][]byte, len(args))
	for _, arg := range args {
		field, value, ok := strings.Cut(arg, "=")
		if !ok || field == "" {
			return nil, fmt.Errorf("expected field=value")
		}
		values[field] = []byte(value)
	}
	return values, nil
}
