// [INPUT]: 读取检查选项和 Go 包模式。
// [OUTPUT]: 报告入口装配模式和退出状态。
// [POS]: 只依据可达代码判定模式，不执行目标应用。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

// Command keelith-check 在构建期检查装配入口的实际执行模式。
package main

import (
	"flag"
	"fmt"
	"os"

	"golang.org/x/tools/go/packages"
)

func main() {
	entry := flag.String("wiring", "", "inspect the named wiring function in one package")
	strict := flag.Bool("require-static", false, "require static wiring (default function: Wire)")
	flag.Parse()
	if *strict && *entry == "" {
		*entry = "Wire"
	}
	if *entry == "" {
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
	if failed {
		os.Exit(1)
	}
}
