package dataloc

import (
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// StripRedundantSourceRootCd removes a leading literal cd naming recordedDir
// before execution in a materialized copy of that source root. AND sequences
// and separate same-shell statements are supported. Other targets, dynamic
// words, redirects, assignments and nonsequential operators remain unchanged.
// The executable remainder is sliced from the source, never printed or requoted.
// Tilde spellings must be unquoted and match without consulting HOME; directory
// comparison permits trailing slashes but never resolves aliases or dot segments.
func StripRedundantSourceRootCd(command, recordedDir string) string {
	if !rootedPath(recordedDir) {
		return command
	}
	file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
	if err != nil || len(file.Stmts) == 0 {
		return command
	}
	first := file.Stmts[0]
	var rest string
	for {
		if first.Negated || first.Background || first.Coprocess || len(first.Redirs) != 0 {
			return command
		}
		head, ok := first.Cmd.(*syntax.BinaryCmd)
		if !ok {
			break
		}
		if head.Op != syntax.AndStmt {
			return command
		}
		// AND lists are left-associated. Keep the tail of the innermost
		// leading cd, including the surrounding list's remaining statements.
		rest = command[head.OpPos.Offset()+2:]
		first = head.X
	}
	word, ok := redundantSourceRootCdWord(first)
	if !ok || !sameRecordedSourceDir(word, recordedDir) {
		return command
	}
	if rest == "" {
		if len(file.Stmts) < 2 {
			return command
		}
		rest = command[first.End().Offset():]
	}
	return strings.TrimLeft(rest, " \t\r\n")
}

func redundantSourceRootCdWord(stmt *syntax.Stmt) (string, bool) {
	call, ok := stmt.Cmd.(*syntax.CallExpr)
	if !ok || len(call.Assigns) != 0 || len(call.Args) != 2 {
		return "", false
	}
	name, ok := literalWord(call.Args[0])
	if !ok || name != "cd" {
		return "", false
	}
	word, ok := literalWord(call.Args[1])
	if !ok || !rootedPath(word) {
		return "", false
	}
	if strings.HasPrefix(word, "~/") {
		// Quoting or escaping the tilde disables shell home expansion.
		prefix, ok := call.Args[1].Parts[0].(*syntax.Lit)
		if !ok || !strings.HasPrefix(prefix.Value, "~/") {
			return "", false
		}
	}
	return word, true
}

func sameRecordedSourceDir(word, recordedDir string) bool {
	if word == recordedDir {
		return true
	}
	// Keep all-slash roots literal; a leading double slash can have
	// implementation-defined semantics. Dot segments can cross symlinks.
	return strings.Trim(recordedDir, "/") != "" &&
		strings.TrimRight(word, "/") == strings.TrimRight(recordedDir, "/")
}

func rootedPath(p string) bool {
	return strings.HasPrefix(p, "/") || strings.HasPrefix(p, "~/")
}
