/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package loom

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// gatedDebugLoggers names, per package directory, the debug loggers whose
// calls sit on paths that run per item (a filter, a task, a bid, a request, a
// stored chunk) and must cost nothing while their namespace is off.
var gatedDebugLoggers = map[string][]string{
	"core/internal/bloom": {"dbgBloom"},
	"core/task":           {"dbgTaskDomain", "dbgTaskResources", "dbgTaskTypes"},
	"core/task/artifacts": {"dbgArtifacts", "dbgTaskArtifacts"},
	"core/task/bidding":   {"dbg", "dbgBidding"},
	"core/task/gateway":   {"dbg", "dbgGateway"},
	"core/task/queue":     {"dbg", "dbgQueue"},
	"core/task/transport": {"dbgTaskTransport"},
	"node":                {"dbgConfig", "dbgHTTP"},
	"node/handlers":       {"dbgNodeHandler"},
	"node/storage":        {"dbgBackend", "dbgDisk", "dbgStorage"},
}

// A disabled argus Printf returns at once, but Go has already boxed its
// arguments, so a string or a number passed to it allocates on every call.
// Every call through a logger gatedDebugLoggers names that passes anything but
// constant literals therefore sits inside 'if <logger>.Enabled() { ... }'.
func TestDebugCallsWithArgumentsAreGatedOnTheirLogger(t *testing.T) {
	for dir, names := range gatedDebugLoggers {
		loggers := map[string]bool{}
		for _, n := range names {
			loggers[n] = true
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read %s: %v", dir, err)
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(dir, e.Name())
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatalf("parse %s: %v", path, err)
			}
			for _, at := range ungatedDebugCalls(f, loggers) {
				t.Errorf("%s: %s passes arguments outside 'if %s.Enabled()'", fset.Position(at.pos), at.call, at.logger)
			}
		}
	}
}

type debugCall struct {
	pos    token.Pos
	call   string
	logger string
}

// ungatedDebugCalls lists the calls through loggers in f that pass a
// non-literal argument and are not inside an if whose condition is that
// logger's Enabled().
func ungatedDebugCalls(f *ast.File, loggers map[string]bool) []debugCall {
	var found []debugCall
	var gates []string
	var walk func(n ast.Node) bool
	walk = func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.IfStmt:
			if n.Init != nil {
				ast.Inspect(n.Init, walk)
			}
			ast.Inspect(n.Cond, walk)
			gate := enabledGate(n.Cond)
			gates = append(gates, gate)
			ast.Inspect(n.Body, walk)
			gates = gates[:len(gates)-1]
			if n.Else != nil {
				ast.Inspect(n.Else, walk)
			}
			return false
		case *ast.CallExpr:
			sel, ok := n.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			recv, ok := sel.X.(*ast.Ident)
			if !ok || !loggers[recv.Name] {
				return true
			}
			args := n.Args
			switch sel.Sel.Name {
			case "Printf", "Logf":
				if len(args) > 0 {
					args = args[1:]
				}
			case "Println", "Log":
			default:
				return true
			}
			literal := true
			for _, a := range args {
				if _, ok := a.(*ast.BasicLit); !ok {
					literal = false
				}
			}
			if literal {
				return true
			}
			for _, g := range gates {
				if g == recv.Name {
					return true
				}
			}
			found = append(found, debugCall{pos: n.Pos(), call: recv.Name + "." + sel.Sel.Name, logger: recv.Name})
		}
		return true
	}
	ast.Inspect(f, walk)
	return found
}

// enabledGate returns the logger name when cond holds only if '<logger>.Enabled()'
// does: the call itself, or a '&&' with it on either side. Otherwise "".
func enabledGate(cond ast.Expr) string {
	if paren, ok := cond.(*ast.ParenExpr); ok {
		return enabledGate(paren.X)
	}
	if bin, ok := cond.(*ast.BinaryExpr); ok && bin.Op == token.LAND {
		if g := enabledGate(bin.X); g != "" {
			return g
		}
		return enabledGate(bin.Y)
	}
	call, ok := cond.(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return ""
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Enabled" {
		return ""
	}
	if id, ok := sel.X.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}
