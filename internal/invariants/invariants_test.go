package invariants_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestArchitecturalInvariants enforces AGENTS.md systems & networking invariants across the
// entire codebase via Go AST inspection so regressions are caught automatically in CI:
//  1. Zero references to http.DefaultClient or http.DefaultTransport in production code.
//  2. Zero direct PostgreSQL / database/sql imports inside internal/gateway (no hot-path DB blocking).
//  3. Zero CGO ("C") imports anywhere in cmd/ or internal/ (pure-Go invariant).
func TestArchitecturalInvariants(t *testing.T) {
	root := filepath.Join("..", "..")
	fset := token.NewFileSet()

	for _, dir := range []string{"cmd", "internal"} {
		base := filepath.Join(root, dir)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}

			file, parseErr := parser.ParseFile(fset, path, nil, 0)
			if parseErr != nil {
				t.Errorf("parse %s: %v", path, parseErr)
				return nil
			}

			relPath, _ := filepath.Rel(root, path)
			relSlash := filepath.ToSlash(relPath)

			// Check imports: zero CGO anywhere; zero direct DB imports in internal/gateway.
			for _, imp := range file.Imports {
				impPath := strings.Trim(imp.Path.Value, `"`)
				if impPath == "C" {
					t.Errorf("AGENTS.md Invariant #6 violated: CGO import \"C\" found in %s", relSlash)
				}
				if strings.HasPrefix(relSlash, "internal/gateway/") {
					if strings.Contains(impPath, "jackc/pgx") || impPath == "database/sql" {
						t.Errorf("AGENTS.md Invariant #3 violated: direct DB import %q in hot-path handler %s", impPath, relSlash)
					}
				}
			}

			// Check selector expressions: zero http.DefaultClient / http.DefaultTransport.
			ast.Inspect(file, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				ident, ok := sel.X.(*ast.Ident)
				if !ok || ident.Name != "http" {
					return true
				}
				if sel.Sel.Name == "DefaultClient" || sel.Sel.Name == "DefaultTransport" {
					pos := fset.Position(sel.Pos())
					t.Errorf("AGENTS.md Invariant #1 violated: forbidden http.%s at %s:%d", sel.Sel.Name, relSlash, pos.Line)
				}
				return true
			})

			return nil
		})
		if err != nil {
			t.Fatalf("walk %s failed: %v", base, err)
		}
	}
}
