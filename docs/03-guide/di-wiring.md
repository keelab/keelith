# 依赖注入与 Wiring

**生成了 Go 文件，不代表构造函数已经静态连接。** 判断依据是入口实际调用了什么。

| 方式 | 校验时机 | 执行行为与用途 |
| --- | --- | --- |
| `di.Build[T]` | `di.Validate[T]` 可预检依赖，`Build` 在运行时解析 | 反射调用构造函数，适合按模块组合、覆盖和共享资源 |
| `di.GenerateBootstrapGo` | 编译器检查包装函数及根类型 | `runtime-bootstrap`，仍由 `di.Build` 构图 |
| `di.GenerateManifestGo` | 生成时校验图描述 | 写入 Go 字符串常量，用于漂移检查和诊断，不执行装配 |
| 独立 CLI 的静态 Wiring | 编译器检查每个直接调用的签名 | `static-wiring`，按生成的代码调用构造函数；连接失败等错误仍在运行时返回 |

## 同一个根对象的四种写法

假设包 `demo` 中的 `NewRepo()` 返回 `*Repo`，`NewServer(*Repo)` 返回 `*Server`。

```go
var Module = di.MustModule("server", di.Provide(NewRepo), di.Provide(NewServer))
```

**运行时 DI**：`Validate` 不创建资源，也不保证构造函数执行成功。运行时由调用方关闭图，或将图交给应用的 `keelith.WithGraph`。

```go
desc, err := di.Validate[*Server](Module)
if err != nil { return err }
graph, server, err := di.Build[*Server](ctx, Module)
if err != nil { return err }
// 使用 server，退出时调用 graph.Close(ctx)。
```

**类型化 bootstrap**：调用 `di.GenerateBootstrapGo(di.BootstrapSpec{Package: "demo", Function: "Wire", Root: "*Server", Module: "Module"})`，检查返回的错误，将源码写入同一个包。生成的入口如下：

```go
// Keelith-Wiring-Mode: runtime-bootstrap
func Wire(ctx context.Context) (*di.Graph, *Server, error) {
    return di.Build[*Server](ctx, Module)
}
```

**Manifest**：`di.GenerateManifestGo("demo", "Manifest", desc)` 将上面的图描述嵌入 `const Manifest`。只生成这个文件不会创建 `Wire`，也不会改变已有入口的装配方式。

**静态 Wiring**：下面是等价的最小直接调用链。它不读取 `Module`。

```go
func Static() *Server {
    repo := NewRepo()
    return NewServer(repo)
}
```

独立的 `keelith-cli` 在 `service` 模板中通过 `keelith x wiring sync` 生成 `internal/keelithgen/application.keelith.gen.go`。`NewApplication` 委托同包的 `newApplication` 直接调用业务构造函数和 `keelith.New`。`dependency-graph.json` 是图描述，不是装配入口。

## 在 CI 中检查装配模式

在包含 `cmd/keelith-check` 的 Keelith 源码根目录构建工具：

```bash
go build -o /tmp/keelith-check ./cmd/keelith-check
```

切换到业务模块根目录。假设上述入口位于 `./demo`，只有 manifest 的包位于 `./manifestonly`。以下各行独立执行：

```bash
/tmp/keelith-check -wiring Wire ./demo                   # runtime-bootstrap，退出 0
/tmp/keelith-check --require-static ./demo               # 默认检查 Wire，退出 1
/tmp/keelith-check -wiring Static --require-static ./demo # static-wiring，退出 0
/tmp/keelith-check --require-static ./manifestonly       # 找不到入口，unknown，退出 1
# 独立 CLI 的 service 模板：
/tmp/keelith-check -wiring NewApplication --require-static ./internal/keelithgen
```

每次检查一个包中的一个顶层函数。标准输出格式为 `entry=包路径.函数名 mode=模式`，失败原因写入标准错误。检查器使用 Go 类型信息和 SSA 追踪同包调用，包括别名、泛型和立即执行的闭包。它不执行应用，也不把文件名、注释或 manifest 当作静态装配的证明。

- 调用链到达 `di.Build` 或 `di.BuildRoots` 时，报告 `runtime-bootstrap`。只有显式要求静态装配时才拒绝它。
- 静态检查要求成功路径的首个返回值可追溯到 `New…` 或 `new…` 具名构造函数。它允许生成代码在 `defer` 中调用清理栈。
- 未找到入口、动态分派、反射调用、调用可能依赖 `di` 的外部包，或无法确认根对象来源时，报告 `unknown` 并退出 1。检查器不展开外部包的函数体，不替代集成测试。

组件的字符串依赖另用 [`-components` 检查](../04-components/lifecycle.md#4-构建期组件拓扑检查)。

## 模块边界：向下传输入，向上导出结果

`di.Provide` 注册构造函数。`di.As((*Repository)(nil))` 将结果绑定到接口。普通结果用 `di.Export` 或 `di.ExportNamed` 显式公开，未导出的 DAO 仍属于子模块。

```go
type services struct {
    di.In
    Names []string `di:",group=services"`
}

func feature(name string) di.Module {
    return di.MustModule(name,
        di.Require((**Pool)(nil)),
        di.Provide(NewRepo), // NewRepo(*Pool) *Repo，仅本模块可见
        di.Provide(func(*Repo) string { return name }, di.Grouped("services")),
        di.ExportGroup((*string)(nil), "services"),
    )
}

var root = di.MustModule("root",
    di.Provide(NewPool, di.WithClose()),
    di.IncludeWith(feature("a"), di.FromParent((**Pool)(nil))),
    di.IncludeWith(feature("b"), di.FromParent((**Pool)(nil))),
    di.Provide(func(in services) []string { return in.Names }),
)
```

`di.Build[[]string](ctx, root)` 返回的分组为 `[a b]`。分组按元素类型和组名匹配。本地贡献在前，子模块贡献按 `Include` 或 `IncludeWith` 顺序追加。没有可见贡献时，消费者得到空切片。声明 `ExportGroup` 却没有对应贡献时，校验失败。向更高一层公开时必须逐层导出。

`Require` 和 `FromParent` 的参数是绑定类型的指针，因此 `*Pool` 使用 `(**Pool)(nil)`。命名输入使用 `RequireNamed` 和 `FromParentNamed`。父子双方都必须声明连接，普通 `Include` 不会自动向父模块查找。两个子模块共享原图中的同一个应用级实例；下一级仍须单独连接。`Validate` 和 `Build` 均检查缺失、重复和冲突的输入，以及可达依赖环。

## 资源所有权

上例假设 `NewPool` 返回 `*Pool` 或 `(*Pool, error)`，且 `*Pool` 实现 `io.Closer`。只有显式指定 `di.WithClose()` 才转移所有权。构造成功后，图将 `Close` 加入原有 `di.Cleanup` 栈。后续构造失败或首次调用 `Graph.Close` 时，图按逆序释放资源；单个关闭错误不会阻止其他清理，调用方可用 `errors.Is` 检查错误链。

`WithClose` 不接受借用的 `di.Value`、`Out`、瞬态提供者、装饰器、显式 `Cleanup` 或 `app.Component`。不能用 `Lazy` 在构图后新建图托管的资源。普通 `Close()` 不接收上下文；需要取消、超时或关闭其他对象时，继续返回显式 `di.Cleanup`。
