// [INPUT]: 使用生成的 bootstrap、manifest 和同包入口。
// [OUTPUT]: 验证真实构造调用、间接运行时构图和未知模式。
// [POS]: 不执行示例代码，覆盖装配检查的判定边界。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package main

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/keelab/keelith/di"
	"golang.org/x/tools/go/packages"
)

func TestInspectWiringMode(t *testing.T) {
	bootstrap, err := di.GenerateBootstrapGo(di.BootstrapSpec{
		Package: "demo", Function: "Wire", Root: "*Server", Module: "Module",
	})
	if err != nil || !bytes.Contains(bootstrap, []byte("Keelith-Wiring-Mode: runtime-bootstrap")) {
		t.Fatalf("bootstrap: %s, %v", bootstrap, err)
	}
	manifest, err := di.GenerateManifestGo("demo", "Manifest", di.Description{Root: "*Server"})
	if err != nil {
		t.Fatal(err)
	}
	const source = `// Keelith-Wiring-Mode: static-wiring
package demo
import ("context"; d "github.com/keelab/keelith/di")
type Server struct{}
var Module d.Module
func NewServer() *Server { return &Server{} }
func Direct() (*Server, error) { s := NewServer(); return s, nil }
func Wrapped(ctx context.Context) (*d.Graph, *Server, error) { return Wire(ctx) }
func NewIndirect(ctx context.Context) *Server { _, s, _ := d.Build[*Server](ctx, Module); return s }
func Indirect(ctx context.Context) *Server { return NewIndirect(ctx) }
func Closure(ctx context.Context) *Server { func(){ Wire(ctx) }(); return NewServer() }
func newGeneric[T any](ctx context.Context) T { _, s, _ := d.Build[T](ctx, Module); return s }
func Generic(ctx context.Context) *Server { return newGeneric[*Server](ctx) }
func newApplication() (*Server, error) { return NewServer(), nil }
func Forward() (*Server, error) { return newApplication() }
func WithError(err error) (*Server, error) {
    if err != nil { return nil, err }
    return NewServer(), nil
}
func NewEmpty() *Server { return nil }
func NoEvidence() *Server { return NewEmpty() }
func Dynamic(f func() *Server) *Server { return f() }
func Empty() *Server { NewServer(); return nil }
`
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	files := []string{filepath.Join(dir, "entry.go"), filepath.Join(dir, "bootstrap.go"), filepath.Join(dir, "manifest.go")}
	pkgs, err := packages.Load(&packages.Config{
		Mode:    packages.LoadSyntax,
		Overlay: map[string][]byte{files[0]: []byte(source), files[1]: bootstrap, files[2]: manifest},
	}, files...)
	if err != nil || len(pkgs) != 1 || packages.PrintErrors(pkgs) != 0 {
		t.Fatalf("load wiring fixtures: %v, %v", pkgs, err)
	}
	for entry, want := range map[string]string{
		"Wire": runtimeBootstrap, "Wrapped": runtimeBootstrap, "Indirect": runtimeBootstrap,
		"Closure": runtimeBootstrap, "Generic": runtimeBootstrap, "NoEvidence": unknownWiring,
		"Direct": staticWiring, "WithError": staticWiring, "Forward": staticWiring, "Manifest": unknownWiring,
		"Dynamic": unknownWiring, "Empty": unknownWiring,
	} {
		if got, reason := inspectWiringMode(pkgs[0], entry); got != want || (got != staticWiring && reason == "") {
			t.Errorf("%s: got %s (%s), want %s", entry, got, reason, want)
		}
	}
}
