// [INPUT]: 读取检查选项和 Go 包模式。
// [OUTPUT]: 报告装配模式、组件拓扑错误和退出状态。
// [POS]: 两种检查共用类型信息，不执行目标应用。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

// Command keelith-check 在构建期检查装配入口与组件拓扑。
package main

import (
	"flag"
	"fmt"
	"os"

	"golang.org/x/tools/go/packages"
)

func main() {
	components := flag.Bool("components", false, "check statically known app.Component dependencies")
	entry := flag.String("wiring", "", "inspect the named wiring function in one package")
	strict := flag.Bool("require-static", false, "require static wiring (default function: Wire)")
	flag.Parse()
	if *strict && *entry == "" {
		*entry = "Wire"
	}
	if !*components && *entry == "" {
		flag.Usage()
		os.Exit(2)
	}

	patterns := flag.Args()
	if len(patterns) == 0 {
		patterns = []string{"."}
	}
	pkgs, err := packages.Load(&packages.Config{Mode: packages.LoadSyntax}, patterns...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "keelith-check: load packages:", err)
		os.Exit(1)
	}
	if packages.PrintErrors(pkgs) > 0 {
		os.Exit(1)
	}
	if len(pkgs) == 0 || (*entry != "" && len(pkgs) != 1) {
		fmt.Fprintln(os.Stderr, "keelith-check: specify at least one package, exactly one for -wiring")
		os.Exit(1)
	}
	failed := false
	if *entry != "" {
		mode, reason := inspectWiringMode(pkgs[0], *entry)
		fmt.Printf("entry=%s.%s mode=%s\n", pkgs[0].PkgPath, *entry, mode)
		failed = mode == unknownWiring || (*strict && mode != staticWiring)
		if failed && reason != "" {
			fmt.Fprintln(os.Stderr, "keelith-check:", reason)
		}
	}
	if *components {
		for _, pkg := range pkgs {
			for _, diagnostic := range checkComponents(pkg) {
				fmt.Fprintln(os.Stderr, diagnostic)
				failed = true
			}
		}
	}
	if failed {
		os.Exit(1)
	}
}
