# 配置管理与动态环境

在云原生微服务中，配置管理不仅需要支持静态的 YAML/JSON 文件解析，更需要满足**环境变量覆盖（12-Factor App）、运行期动态热重载、强类型结构体绑定与拼写防呆严格校验**等生产要求。

Keelith 通过统一的 `config` 体系，将多源配置与应用生命周期紧密结合。

---

## 1. 快速上手：文件与环境变量融合

在应用构造中，通过 `keelith.WithConfigFile` 开启标准配置运行时：

```go
package main

import (
	"context"
	"time"

	"github.com/keelab/keelith"
)

func main() {
	app, err := keelith.New(
		keelith.WithName("order-service"),
		keelith.WithHTTP("127.0.0.1:8080"),

		// 启用标准配置文件与环境变量注入
		keelith.WithConfigFile(
			"configs/app.yaml",
			// 1. 环境变量前缀映射：例如 ORDER_HTTP__ADDRESS 会覆盖 http.address
			keelith.WithConfigEnvPrefix("ORDER"),
			// 2. 配置轮询热更新检查间隔
			keelith.WithConfigPollInterval(5*time.Second),
		),
	)
	if err != nil {
		panic(err)
	}

	_ = app.Run(context.Background())
}
```

> [!IMPORTANT]
> **延迟加载原则**：
> 配置文件的读取与解析是在 `Application.Run` 开始时触发，而不是在 `keelith.New` 构造函数执行期间。这确保了在应用构造阶段不会因磁盘 I/O 阻塞或配置暂未下发而引发崩溃。

---

## 2. 强类型结构体绑定 (Typed Binding)

为了避免在业务代码中散落硬编码的键名字符串，Keelith 提供了强类型的配置绑定。定义与 YAML 对应的 Go 结构体：

```go
package config

import (
	"time"
)

type DatabaseConfig struct {
	Driver          string        `json:"driver" yaml:"driver"`
	DSN             string        `json:"dsn" yaml:"dsn"`
	MaxOpenConns    int           `json:"max_open_conns" yaml:"max_open_conns"`
	MaxIdleConns    int           `json:"max_idle_conns" yaml:"max_idle_conns"`
	ConnMaxLifetime time.Duration `json:"conn_max_lifetime" yaml:"conn_max_lifetime"`
}

type ServerConfig struct {
	HTTPAddress string        `json:"http_address" yaml:"http_address" required:"true"`
	ReadTimeout time.Duration `json:"read_timeout" yaml:"read_timeout" default:"5s"`
}
```

应用可以用 `config.LoadComponent` 一次完成强类型组件、配置管理器和首次加载。`Value` 是当前配置的独立副本。`Component` 和 `Manager` 用于后续热更新与生命周期控制：

```go
source, err := env.New(
    "ORDER_",
    env.WithNamespace("server"),
    env.WithAllowedFields("http_address", "read_timeout"),
)
if err != nil {
    return err
}

loaded, err := config.LoadComponent[ServerConfig](
    ctx,
    "server",
    "server",
    []config.Source{source},
    config.WithComponentNormalizer(func(value ServerConfig) (ServerConfig, error) {
        value.HTTPAddress = strings.TrimSpace(value.HTTPAddress)
        return value, nil
    }),
)
if err != nil {
    return err
}
serverConfig := loaded.Value
_ = serverConfig

go func() {
    _ = loaded.Manager.Watch(ctx)
}()
```

当应用需要自行决定首次加载时机时，使用 `config.NewComponentManager`。它只构造并绑定组件，不读取配置：

```go
component, manager, err := config.NewComponentManager[ServerConfig](
    "server",
    "server",
    []config.Source{source},
)
if err != nil {
    return err
}
if _, err := manager.Load(ctx); err != nil {
    return err
}
serverConfig, ok := component.Current()
if !ok {
    return errors.New("server config is not loaded")
}
_ = serverConfig
```

`required:"true"` 会拒绝缺失或空白字符串。`default:"..."` 只在字段缺失时生效，并按字段类型解码。`WithComponentNormalizer` 在字段解码后、校验器运行前执行，适合统一 URL、地址和枚举值的规范化。

旧版的 `NewTypedBinding` 示例已不再适用。typed Component 直接通过 `WithBindings` 接入 Manager，或使用上面的两个组合函数。

### 环境变量源的作用域组合

`env.NewScoped` 一次表达前缀、命名空间和字段白名单，避免在每个调用点重复拼接 `WithNamespace` 和 `WithAllowedFields`。空的 `allowedFields` 表示不启用字段过滤：

```go
source, err := env.NewScoped(
    "ORDER_",
    "server",
    []string{"http_address", "read_timeout"},
)
```

额外环境源选项仍可继续传入，例如 `env.WithLoadOnly()`：

```go
source, err := env.NewScoped(
    "ORDER_",
    "server",
    []string{"http_address", "read_timeout"},
    env.WithLoadOnly(),
)
```

---

## 3. 严格模式与拼写防呆校验 (Strict Mode)

运维人员在修改配置 YAML 时，最容易发生拼写错误（例如将 `timeout` 误写为 `time_out`），导致默认值生效引发不可预知的线上事故。

Keelith 提供了 `WithConfigStrict` 机制，强制校验未识别字段：

```go
keelith.WithConfigFile(
    "configs/app.yaml",
    // 开启严格模式：任何未在 knownFields 中声明的多余字段都会导致加载报错
    keelith.WithConfigStrict(),
    keelith.WithConfigKnownFields(
        "http.address",
        "http.timeout",
        "database.driver",
        "database.dsn",
        "redis.addr",
    ),
)
```

如果 YAML 文件中出现了类似 `database.dsnn: "..."` 的笔误，应用在 `Run` 启动初期的校验阶段就会立即阻止服务启动，并打印出具体不认识的字段名，提前拦截事故。

---

## 4. 环境变量覆盖规则

Keelith 使用双下划线 `__` 表示层级嵌套：

| 环境变量名 | 对应配置项路径 | 转换说明 |
| :--- | :--- | :--- |
| `ORDER_HTTP__ADDRESS` | `http.address` | 顶级前缀 `ORDER_`，双下划线转为点 `.` |
| `ORDER_DATABASE__MAX_OPEN_CONNS` | `database.max_open_conns` | 单下划线保留为字段内部下划线 |
| `ORDER_REDIS__TIMEOUT` | `redis.timeout` | 自动将字符串如 `"3s"` 解析为 `3 * time.Second` |

---

## 5. 敏感凭证管理与安全脱敏

> [!CAUTION]
> **生产安全禁令**：
> 1. 绝对不要将明文的数据库密码、云厂商 API Key、私钥直接提交到 Git 仓库中的 `config.yaml` 中。
> 2. 生产环境敏感值应通过容器环境变量（Kubernetes Secret 挂载）动态注入。
> 3. Keelith 的 `Application.Describe()` 与日志组件已针对 DSN、Password、Secret 执行了自动掩码处理（Redaction）。在编写业务日志时，也请遵循同样规范，杜绝打印敏感凭证。
