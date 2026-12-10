# 异步任务与消息基础：课程源码对照

这里提供课程六篇正文完成后的 Go 项目完整版本，用于比较文件结构、运行结果和 SQL 状态。学习时请先跟随正文逐步创建项目；不需要先下载本仓库。

## 环境

- Go 1.23 或更高版本（`go.mod` 声明的语言版本为 Go 1.23）
- 已验证的构建版本：Windows Go 1.25.7、Linux Go 1.25.14
- MySQL 8.0.16 或更高版本
- Redis 6.2 或更高版本

创建专用数据库 `go_async_message_lab` 后配置连接。数据库必须是课程专用库；程序迁移只创建课程文件声明的表，不会删除数据库或既有表。Redis 使用 `messaging-lab:` 前缀。

Windows PowerShell：

```powershell
$env:MYSQL_DSN = 'root:你的密码@tcp(127.0.0.1:3306)/go_async_message_lab?parseTime=true&loc=UTC'
$env:REDIS_URL = 'redis://127.0.0.1:6379/0'
```

Linux bash：

```sh
export MYSQL_DSN='root:你的密码@tcp(127.0.0.1:3306)/go_async_message_lab?parseTime=true&loc=UTC'
export REDIS_URL='redis://127.0.0.1:6379/0'
```

不要把包含口令的环境值提交到 Git。

## 编译与检查

在本目录运行：

```text
go mod tidy
gofmt -w .
go test ./...
go vet ./...
```

创建课程表和 Redis 消费组：

```text
go run . -command init
```

提交申请、处理任务、发布事件和消费事件的完整顺序见课程最后一篇。集成测试仅应连接专用课程数据库和 Redis；测试会拒绝数据库名不为 `go_async_message_lab` 的连接。

课程使用合成退款申请和本地规则，不连接支付渠道，也不向真实用户发送通知。
