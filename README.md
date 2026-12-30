<<<<<<< HEAD
# Landlady-raft
A lightweight service registry and node manager implemented in Go, powered by Raft consensus. Supports service discovery, health check, distributed high availability, persistent storage with BoltDB.Landlady 是一个轻量级分布式服务注册与发现组件。借助 Raft 共识保证集群数据强一致，内置节点健康检查、动态扩缩容、快照持久化能力，适合学习分布式共识、微服务注册中心原理。
=======
# Landlady

> 一个用 Go 编写的轻量级微服务节点管理工具：用 Raft 保证多个管理节点之间的强一致，用 BoltDB 保存服务目录和健康状态，用文件快照加快恢复。

Landlady 管理和展示的是**你已经登记的业务服务**，例如订单 API、用户服务或数据库连接入口。它会保存节点清单、定期做健康检查，并把结果复制到整个 Raft 集群。它**不是**进程守护器，也不会替你启动、停止或重启业务进程。

项目目前是一个可运行、可测试的基础版本，适合个人项目、本地学习和少量机器上的小规模部署；生产使用前请先阅读[上线前必读](#上线前必读)。

## 目录

- [能做什么](#能做什么)
- [先分清两个“节点”](#先分清两个节点)
- [用几分钟理解它为什么可靠](#用几分钟理解它为什么可靠)
- [项目结构](#项目结构)
- [开始之前](#开始之前)
- [上手一：单节点和健康检查](#上手一单节点和健康检查)
- [上手二：三节点、停止 leader 与自动选主](#上手二三节点停止-leader-与自动选主)
- [上手三：动态加入和移除 Raft 成员](#上手三动态加入和移除-raft-成员)
- [可选：Docker Compose 三节点](#可选docker-compose-三节点)
- [配置、日志和优雅退出](#配置日志和优雅退出)
- [HTTP 管理接口速查](#http-管理接口速查)
- [测试和 VSCode 工作流](#测试和-vscode-工作流)
- [上线前必读](#上线前必读)
- [常见问题](#常见问题)
- [贡献与许可](#贡献与许可)
- [发布前改名（可选）](#发布前改名可选)

## 能做什么

| 能力 | 现在的实现 |
| --- | --- |
| 强一致、自动选主 | 使用成熟的 [`hashicorp/raft`](https://github.com/hashicorp/raft)（v1.7.3），三个以上投票成员容忍少数派故障，leader 下线后自动重新选举。 |
| 动态加入、缩容 | 通过 `POST /api/v1/cluster/members` 和 `DELETE /api/v1/cluster/members/{id}` 修改 Raft 投票配置，不需要修改初始配置文件。 |
| 服务发现、节点管理 | 提供受 Raft 复制的服务目录 API：登记、查询、部分更新和删除受管服务节点。 |
| 自动健康检查 | 当前 leader 按每个节点的配置定时执行 HTTP 或 TCP 探测，结果通过 Raft 复制；leader 切换后由新 leader 接着检查。 |
| 持久化和快照 | 用 [`bbolt`](https://github.com/etcd-io/bbolt)（v1.4.3）保存 Raft 日志与状态机，支持自动/手工快照、快照恢复和日志重放。 |
| 统一日志 | 自研的轻量包 [`pkg/ggl`](pkg/ggl/logger.go) 封装结构化日志和级别过滤；Hashicorp Raft 的日志也接入 ggl。 |
| 基础管理接口 | 查询集群成员、节点状态、leader 和 Raft 诊断信息；优雅处理 `SIGINT` / `SIGTERM`。 |
| 工程化 | 单元测试、真实多进程 E2E、健康检查示例、VSCode 任务和调试配置、GitHub Actions CI、Dockerfile 与 Compose 示例。 |

直接依赖只有 `hashicorp/raft`、它使用的文件日志存储 `raft-boltdb/v2`、`bbolt`、`yaml.v3`，以及 Raft 日志适配用到的 `go-hclog`；其余都是这些库的间接依赖。`pkg/ggl` 自身只使用标准库。没有引入 Web 框架、服务网格或外部数据库。

## 先分清两个“节点”

这两个概念在 Landlady 中**故意分开存储**，初学时最容易混淆：

| 名称 | 是什么 | 存在哪里 |
| --- | --- | --- |
| **Raft 成员 / 集群成员** | 运行着 Landlady 的进程，参与选主和复制。默认三节点示例里是 `node-1`、`node-2`、`node-3`。 | Hashicorp Raft 自己的配置和日志。 |
| **受管节点 / 服务目录节点** | 你通过 `/api/v1/nodes` 登记的业务实例，例如 `orders-api-1`。它不运行 Raft。 | 复制状态机，持久化到 `fsm.db`。 |

因此：

- 删除一个服务目录节点，不等于把它从 Raft 集群里移除。
- 扩容一个 Raft 成员，不会自动登记一个新的业务服务。
- Raft 成员间使用 `raft_address` 通信；健康检查访问的是受管节点的 `address` 或 `health_check.target`。

## 用几分钟理解它为什么可靠

1. **写请求交给 leader。** 登记节点、更新节点、提交健康报告、修改成员配置都会先到 leader。leader 把操作写入 Raft 日志，复制给多数成员并确认提交后，才应用到状态机并返回成功。
2. **多数派存活就能工作。** 投票成员数为 3 时，需要 2 个成员存活；停止 1 个 leader 后，其余 2 个会选出新 leader。只有 1 个成员时，停止它就没有多数派了。

| 投票成员数 | 一次写/选主需要 | 可同时故障的成员数 |
| ---: | ---: | ---: |
| 1 | 1 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |

   偶数个成员通常不比少一个的奇数方案更耐故障，例如 4 个成员仍需要 3 个，只容忍 1 个故障。所以优先使用 3 或 5 个投票成员。
3. **状态机是确定性的。** 同一个命令在所有成员上按同一顺序应用，写入 BoltDB 的操作是一个事务，不会出现半更新。
4. **快照相当于“存档”。** 日志变多后，FSM 把当前全部受管节点写成快照，Raft 就能截断旧日志。重启或落后太多的成员会安装快照，再重放后面的日志。损坏或带未知字段的快照会被拒绝，不会覆盖现有数据。
5. **读有快有稳。** 默认的列表/详情读走本地状态机，延迟低，但 follower 可能暂时落后；给支持它的读接口加 `?consistent=true` 会要求 leader 完成一次线性一致读。写操作和强一致读只能由 leader 处理，**不会自动替客户端转发**；follower 返回 `503 not_leader`，并尽量附上当前 leader 的地址。

leader 选举和切换到新 leader 通常需要秒级时间，不保证零中断。切换期间的请求可能失败或超时，客户端应重新查询 leader 后重试。

## 项目结构

```text
Landlady/
├── cmd/landlady/                 # 程序入口：加载配置、组装模块、信号和优雅退出
├── internal/
│   ├── api/                      # 管理 HTTP API、Bearer 鉴权、JSON 校验、错误映射
│   ├── config/                   # 默认值、YAML、环境变量、命令行覆盖与校验
│   ├── consensus/                # hashicorp/raft 封装、FSM、命令、成员管理、快照
│   ├── health/                   # HTTP/TCP 探针、leader 调度、并发去重、上报结果
│   ├── model/                    # Node、HealthCheck、状态与输入校验
│   └── storage/                  # BoltDB 中的节点状态机读写与替换
├── pkg/ggl/                      # 自研轻量日志封装、级别/格式过滤、Raft 日志适配
├── configs/
│   ├── config.yaml               # 单节点示例
│   └── node/node-{1..4}.yaml     # 本地三节点和待加入的第四个成员
├── deployments/                  # Dockerfile、Compose 三节点示例、.env.example
├── examples/healthserver/        # 可被健康检查的演示 HTTP 服务
├── scripts/                      # smoke.ps1 / smoke.sh：运行真实多进程 E2E
├── tests/e2e/                    # 构建并运行真实二进制文件的端到端测试
├── docs/API.md                   # 完整接口说明：字段、校验、错误码和示例
├── .vscode/                      # 推荐扩展、格式设置、任务与 F5 调试配置
├── .github/workflows/ci.yml      # GitHub Actions：格式、vet、测试与 E2E
├── go.mod / go.sum
├── README.md
└── LICENSE
```

运行时会在 `data_dir` 下生成 `raft.db`、`fsm.db` 和 `snapshots/`；默认 `./data` 已被 `.gitignore` 忽略，不要提交。

## 开始之前

- 安装 **Go 1.23 或更高版本**，执行 `go version` 确认。
- 本机演示使用下面这些端口，确保它们没有被占用：管理接口 `8080`～`8084`，Raft `7946`～`7949`，演示服务 `18081`。
- Windows 使用 PowerShell 即可；Bash 示例可在 Linux、macOS 或 Git Bash 中使用。
- 只有想运行 Docker 示例时才需要 Docker Desktop / Docker Engine 和 Compose v2。

在仓库根目录执行。下面的单节点和三节点命令都假设当前环境**没有设置** `LANDLADY_API_TOKEN`；如果你设置过它，请给 `/api/v1` 请求加上 `Authorization: Bearer <token>`（见[配置](#配置日志和优雅退出)），否则会得到 401。

## 上手一：单节点和健康检查

### 1. 编译

PowerShell：

```powershell
go mod download
go build -trimpath -o bin\landlady.exe .\cmd\landlady
.\bin\landlady.exe -version
```

Bash：

```bash
go mod download
go build -trimpath -o bin/landlady ./cmd/landlady
./bin/landlady -version
```

也可以直接运行 `go run ./cmd/landlady -config ./configs/config.yaml`，不需要先编译。

### 2. 启动单节点

PowerShell 新开一个终端（称为“终端 A”）：

```powershell
.\bin\landlady.exe -config .\configs\config.yaml
```

Bash：

```bash
./bin/landlady -config ./configs/config.yaml
```

它监听 `http://127.0.0.1:8080`，Raft 监听 `127.0.0.1:7946`，数据写入 `./data`。保持这个终端开着。再开一个终端查询：

```powershell
Invoke-RestMethod http://127.0.0.1:8080/api/v1/cluster/status | Format-List id,state,is_leader,term,leader_id
```

预期 `id` 为 `landlady-1`、`state` 为 `Leader`、`is_leader` 为 `True`。单节点启动后会快速自选为 leader。`GET http://127.0.0.1:8080/healthz` 返回 `{"status":"ok"}`。

> 第一次启动会创建 `./data`；以后重启会读取已有 Raft 状态，不会重新初始化。

### 3. 启动一个被检查的演示服务

另开一个终端（称为“终端 B”），仍然在仓库根目录：

```powershell
go run ./examples/healthserver
```

它只在 `127.0.0.1:18081` 提供 `GET /healthz`。这只是给你练习登记和探活用的最小服务，不是 Landlady 的一部分。保持它开着，再开终端 C 登记它。

PowerShell：

```powershell
$body = @{
    id           = "orders-api-1"
    name         = "orders-api"
    address      = "127.0.0.1:18081"
    metadata     = @{ env = "dev"; owner = "demo" }
    health_check = @{
        type             = "http"
        target           = "http://127.0.0.1:18081/healthz"
        interval_seconds = 2
        timeout_seconds  = 1
    }
} | ConvertTo-Json -Depth 5

Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8080/api/v1/nodes `
    -ContentType "application/json" -Body $body | Format-List id,status

Start-Sleep -Seconds 3
Invoke-RestMethod http://127.0.0.1:8080/api/v1/nodes/orders-api-1 | ConvertTo-Json -Depth 5
```

Bash（效果相同）：

```bash
curl -sS -X POST http://127.0.0.1:8080/api/v1/nodes \
  -H 'Content-Type: application/json' \
  -d '{"id":"orders-api-1","name":"orders-api","address":"127.0.0.1:18081","metadata":{"env":"dev","owner":"demo"},"health_check":{"type":"http","target":"http://127.0.0.1:18081/healthz","interval_seconds":2,"timeout_seconds":1}}'

sleep 3
curl -sS http://127.0.0.1:8080/api/v1/nodes/orders-api-1
```

登记成功返回 HTTP `201`，`Location` 头是 `/api/v1/nodes/orders-api-1`。新节点的初始 `status` 是 `unknown`；等 leader 完成第一次成功探测后，查询结果应包含：

```json
{
  "status": "healthy",
  "consecutive_failures": 0,
  "health_message": "ok"
}
```

实际响应还包含 `health_check`、`last_checked_at`、`registered_at` 等字段。时间为 UTC 的 RFC3339 格式；`metadata` 为空时可能省略。完整字段见 [docs/API.md](docs/API.md#nodes)。

### 4. 亲手制造一次“节点下线”

在终端 B 按 `Ctrl+C`，等 3 秒左右再查询同一个节点。因为每 2 秒探测一次、超时 1 秒，它会变成：

- `status` 为 `unhealthy`；
- `consecutive_failures` 从 1 开始随着后续失败继续累加；
- `health_message` 包含连接失败原因，例如 connection refused。

重新在终端 B 执行 `go run ./examples/healthserver`，再等一个探测周期，状态会回到 `healthy`，失败计数归零。没有“连续失败 N 次才算下线”的隐藏阈值，**一次失败探测就会如实记为 unhealthy**。

想清理这个演示记录，可以发送 `Invoke-RestMethod -Method Delete http://127.0.0.1:8080/api/v1/nodes/orders-api-1` 或 `curl -X DELETE ...`。完成后可按 `Ctrl+C` 停止 Landlady。

## 上手二：三节点、停止 leader 与自动选主

仓库自带三个可以同时启动的配置。三个节点都必须以 `bootstrap: true` 启动，并使用**同一份初始成员表**。这与单节点演示的 `./data` 不同，三节点各自使用 `./data/node-1/` 等独立目录。

### 1. 启动三个进程

打开三个终端，都留在仓库根目录，分别运行：

```powershell
.\bin\landlady.exe -config .\configs\node\node-1.yaml
.\bin\landlady.exe -config .\configs\node\node-2.yaml
.\bin\landlady.exe -config .\configs\node\node-3.yaml
```

Bash 下把可执行文件换成 `./bin/landlady`。端口分配如下：

| 进程 | Raft 地址 | HTTP 管理地址 | 数据目录 |
| --- | --- | --- | --- |
| node-1 | `127.0.0.1:7946` | `127.0.0.1:8081` | `./data/node-1` |
| node-2 | `127.0.0.1:7947` | `127.0.0.1:8082` | `./data/node-2` |
| node-3 | `127.0.0.1:7948` | `127.0.0.1:8083` | `./data/node-3` |

不要用同一份 `data_dir` 启动两个进程。等几秒，在任意新终端轮询：

```powershell
8081, 8082, 8083 | ForEach-Object {
    $status = Invoke-RestMethod "http://127.0.0.1:$_/api/v1/cluster/status"
    [pscustomobject]@{
        API      = $_
        Node     = $status.id
        State    = $status.state
        IsLeader = $status.is_leader
        Leader   = $status.leader_id
        Term     = $status.term
    }
} | Format-Table -AutoSize
```

Bash 中可直接逐个查看原始 JSON：

```bash
for port in 8081 8082 8083; do
  curl -fsS "http://127.0.0.1:${port}/api/v1/cluster/status"
  printf '\n'
done
```

健康的状态是：三个都能查询，**恰好一个** `is_leader=true`，其余为 `Follower`；三者的 `leader_id` 最终指向同一个成员，term 不为 0。哪一台先当选由选举时序决定，不保证总是 node-1。如果 5 秒后仍没有 leader，先看三个终端是否有端口冲突或连接错误。

### 2. 验证节点间复制

向当前 leader 的管理端口登记一个节点。例如轮询结果显示 node-2（`8082`）是 leader：

```powershell
$body = @{
    id      = "billing-1"
    name    = "billing"
    address = "127.0.0.1:19999"
    health_check = @{ type = "none" }
} | ConvertTo-Json -Depth 4

Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8082/api/v1/nodes `
    -ContentType "application/json" -Body $body | Format-List id,status
```

这里故意用 `type: "none"`，所以节点保持 `unknown`，不会被探活失败干扰。把例子里的 `8082` 换成**你实际的 leader 端口**。随后在 follower 上读：

```powershell
Invoke-RestMethod http://127.0.0.1:8081/api/v1/nodes/billing-1 | Format-List id,name,status
```

即使 8081 不是 leader，也能从它的本地已复制状态机读到 `billing-1`；极短时间的追赶延迟可以用 `?consistent=true` 避免，但该参数要求请求发到 leader。向 follower 发写请求会得到 `503 not_leader`，不会偷偷替你转发。

### 3. 停掉 leader，观察重新选主

1. 根据轮询表找出 `IsLeader=True` 的那一行，记下它的终端和日志里的 `term`。
2. 到那个终端按 `Ctrl+C`。这是优雅退出；跑完的 E2E 测试还会用强制终止进程的方式验证同样的恢复。
3. 等 3～5 秒，重新执行轮询脚本。剩下两个节点中应恰好有一个成为新 leader，`term` 一般会比之前大，新的 `leader_id` 也已更新。这可能发生在 node-1 或 node-3，取决于谁是幸存者。
4. 向**新 leader** 的端口再登记一个节点（例如把上面例子改个 `id`、把 URL 端口改成新 leader 的端口），然后向其他存活 follower 查询，确认新写入仍被复制。
5. 重新用原配置文件启动刚才停止的节点。它会从 leader 追上状态，日志索引/commit index 增长，角色回到 `Follower`。再轮询一次，三个成员的 `leader_id` 应一致。

现在只停了一个成员，所以 3 个投票成员中还有 2 个，满足多数派。**如果再停一个，只剩 1 个就无法选主和提交写请求**；仍存活的节点可以报告本地状态，但不应把它当作最新写入的证据。重新达到多数派后集群恢复。

只想停止练习时，在三个 Landlady 终端分别按 `Ctrl+C`。下次用同样的三个配置启动会接着使用已经持久化的状态。若你想从空白状态重新演示，请先停止全部进程，再备份或删除**仅由你生成的** `./data/node-1`、`./data/node-2`、`./data/node-3`；不要把不同节点的数据目录互相复制。

## 上手三：动态加入和移除 Raft 成员

这是“扩缩容管理集群自身”，不是登记业务服务。需要先完成上手二，保持三个成员运行，并知道当前 leader 的 HTTP 端口。以下假设 leader 端口是 `8083`，请换成实际值。

### 1. 启动一个尚未成为成员的新进程

在第四个终端运行：

```powershell
.\bin\landlady.exe -config .\configs\node\node-4.yaml
```

它监听 API `127.0.0.1:8084`、Raft `127.0.0.1:7949`，配置 `bootstrap: false`，数据目录 `./data/node-4`。它会先启动但不会自己创建一个新集群，此时 `http://127.0.0.1:8084/readyz` 返回 `503 {"status":"not_ready"}`。**先启动空进程没关系，不要对还没运行的管理地址调用添加成员。**

如果这个目录以前加入过旧集群，再次演示动态加入前应先停掉该进程，并备份或清理 `./data/node-4`，让它成为真正的全新节点；也不要把别的节点的数据复制过来。

### 2. 在当前 leader 上添加成员

PowerShell：

```powershell
$member = @{ id = "node-4"; raft_address = "127.0.0.1:7949" } | ConvertTo-Json
$leaderApi = "http://127.0.0.1:8083"

Invoke-RestMethod -Method Post -Uri "$leaderApi/api/v1/cluster/members" `
    -ContentType "application/json" -Body $member | ConvertTo-Json -Depth 5
```

Bash（把 8083 改成实际 leader 端口）：

```bash
curl -sS -X POST http://127.0.0.1:8083/api/v1/cluster/members \
  -H 'Content-Type: application/json' \
  -d '{"id":"node-4","raft_address":"127.0.0.1:7949"}'
```

第一次真正改变配置时返回 `201` 和 `"changed": true`；用相同参数幂等重试会得到 `200` 和 `"changed": false`。成员里的 `suffrage` 是投票权（通常显示为 `Voter`）。如果发给 follower，会返回 `503 not_leader` 和 leader 提示。

Node-4 成为投票成员后开始学习已有日志或安装快照；日志里看到它被复制、应用索引追赶。等几秒后：

```powershell
Invoke-RestMethod http://127.0.0.1:8084/readyz
Invoke-RestMethod http://127.0.0.1:8084/api/v1/cluster/members | ConvertTo-Json -Depth 5
```

它应变为 ready，统计里看到 4 个成员。向 leader 登记或更新一个业务节点，再从 node-4 查询，可以验证它已经参与复制。现在四个投票成员需要 3 个确认，只比三节点多容错一个进程的余量并没有增加；真实扩容建议按 3 → 5 的奇数节奏。

### 3. 缩容：先移出配置，再停进程

在 leader 上移除 node-4：

```powershell
Invoke-RestMethod -Method Delete "http://127.0.0.1:8083/api/v1/cluster/members/node-4"
```

Bash：

```bash
curl -sS -X DELETE http://127.0.0.1:8083/api/v1/cluster/members/node-4
```

成功后返回被移除的成员。然后在 node-4 的终端按 `Ctrl+C`，确认三个原成员仍有一个 leader。**不要只杀进程就认为成员已缩容**：Raft 配置不会因为某台机器离线而自动删除它，直接停掉太多成员会让剩余部分失去多数派。

可以移除当前 leader 自己（前提是还有别的投票成员），剩余成员会重新选主；也可以先对 follower 做缩容以降低抖动。不允许移除最后一个投票成员，会返回 `409 last_voter`。成员变动属于管理操作，应串行进行，不要同时移除多个。

## 可选：Docker Compose 三节点

`deployments/docker-compose.yml` 在私有 bridge 网络中启动三个 Landlady 容器。容器间通过服务 DNS 名访问 Raft；三个管理 API 分别映射到宿主机的 `127.0.0.1:8081`、`8082`、`8083`，Raft 端口不发布到宿主机。每个容器使用独立命名卷。

这需要可用的 Docker 和 Compose v2。Compose 文件要求设置 API token，且该 token 不是用来保护 Raft 流量的（Raft 只在示例私有网络里通信，没有 TLS）。

```powershell
Copy-Item deployments\.env.example deployments\.env
notepad deployments\.env
```

把 `.env` 里的 `LANDLADY_API_TOKEN` 换成自己生成的长随机字符串。`deployments/.env` 已被忽略，不要提交真实密钥。Bash 可用 `cp deployments/.env.example deployments/.env` 再编辑；可用 `openssl rand -hex 32` 生成随机值。

```powershell
docker compose -f deployments/docker-compose.yml --env-file deployments/.env up -d --build
docker compose -f deployments/docker-compose.yml --env-file deployments/.env ps
docker compose -f deployments/docker-compose.yml --env-file deployments/.env logs -f landlady-1
```

首次构建需要下载基础镜像和 Go 模块。`ps` 中服务经过启动探测后应显示 `healthy`；没有立即 healthy 时先看 `logs`。停止并保留命名卷：

```powershell
docker compose -f deployments/docker-compose.yml --env-file deployments/.env down
```

需要**清空**三个容器的数据重新开始时才使用 `down -v`；它会删除本项目的命名卷。

Compose 集群同样要求认证。PowerShell 中把下面变量换成 `.env` 里的值：

```powershell
$token = "<你的 LANDLADY_API_TOKEN>"
$headers = @{ Authorization = "Bearer $token" }
Invoke-RestMethod http://127.0.0.1:8081/api/v1/cluster/status -Headers $headers | Format-List id,state,is_leader
```

Bash：

```bash
export LANDLADY_API_TOKEN='<你的 token>'
curl -fsS -H "Authorization: Bearer $LANDLADY_API_TOKEN" http://127.0.0.1:8081/api/v1/cluster/status
```

其余 `/api/v1/cluster/members`、`/api/v1/nodes` 用法与本地相同，只是需要带 `Authorization` 头，且写请求发给实际 leader 的宿主机端口。`healthz`、`readyz` 不需要 token。注意：健康检查由 leader 容器的网络发起，这时被检查服务的 `127.0.0.1` 指的是 leader 容器自己，不能用来检查你宿主机上的演示服务；需要登记从集群可达的地址。

> Compose 是开发/演示配置，不是经过生产加固的编排模板。它没有配置 Raft TLS、TLS 终止、资源限额或 5 节点跨主机部署。

## 配置、日志和优雅退出

### 配置示例和优先级

[configs/config.yaml](configs/config.yaml) 是带注释的单节点完整示例；[configs/node/](configs/node) 下是三节点、第四成员示例。YAML 字段名写错、出现未知字段或把时长写成没有单位的数字都会在启动时报错。

**优先级从低到高：内置默认值 → YAML → `LANDLADY_*` 环境变量 → 显式传入的命令行参数。** 只有实际传入的命令行开关才会覆盖配置；例如要关闭 `raft.bootstrap`，写 `-raft-bootstrap=false`。`-config` 指定 YAML 路径，`-version` 打印版本后退出。

以下是内置默认值（配置文件可以覆盖它们）：

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `node_id` / `data_dir` | `landlady-1` / `./data` | Raft 节点 ID；数据目录相对于**进程工作目录**，不是 YAML 所在目录。 |
| `raft.bind_address` | `127.0.0.1:7946` | Raft 监听地址。 |
| `raft.advertise_address` | `127.0.0.1:7946` | 告诉其他成员如何连接自己；跨机器时必须换成其他成员可达的地址。 |
| `raft.bootstrap` | `true` | 仅在本地还没有 Raft 状态时，用初始成员表创建集群；已加入的节点重启时保留原配置。 |
| `raft.bootstrap_members` | 空 | 初始投票成员，`id=host:port,id=host:port`。单节点留空表示自己，多节点必须相同且包含自己。 |
| `raft.heartbeat_timeout` | `1s` | Leader 心跳超时；建议先保持默认。 |
| `raft.election_timeout` | `1s` | 选举超时；建议先保持默认。 |
| `raft.leader_lease_timeout` | `500ms` | leader 租约检查间隔。 |
| `raft.commit_timeout` | `50ms` | 提交批次超时。 |
| `raft.snapshot_interval` | `2m` | 自动快照的检查周期。 |
| `raft.snapshot_threshold` | `8192` | 触发自动快照的日志条数阈值。 |
| `raft.trailing_logs` | `10240` | 快照后保留的尾部日志条数，用于帮助慢成员追赶。 |
| `raft.snapshot_retain` | `3` | 保留的最近快照数量。 |
| `raft.apply_timeout` | `5s` | 等待状态机应用一轮日志的超时。 |
| `raft.read_timeout` | `3s` | 等待 leader 强一致读屏障的超时。 |
| `api.listen_address` | `127.0.0.1:8080` | HTTP 管理接口地址。 |
| `api.token` | 空 | 可选 Bearer token；空表示不启用 API 认证，不适合暴露到不可信网络。 |
| `health.sweep_interval` | `1s` | leader 检查哪些探针到期的周期。 |
| `health.default_interval` | `15s` | 节点没有设置 `interval_seconds` 时的探测周期。 |
| `health.default_timeout` | `2s` | 节点没有设置 `timeout_seconds` 时的单次超时。 |
| `health.max_concurrent_checks` | `16` | leader 同时在途的最大探测数量。 |
| `logging.level` | `info` | `debug` / `info` / `warn` / `error`。 |
| `logging.format` | `console` | `console` 给人读，`json` 便于日志采集器解析。 |
| `logging.output` | `stdout` | `stdout`、`stderr` 或文件路径（目录不存在会创建）。 |
| `logging.add_source` | `false` | 是否附带源码文件与行号。 |

Raft 的多个超时值是相互关联的，调小不一定更快，还可能让集群频繁选主。没有明确压测依据时保持示例值。

### 环境变量

| 环境变量 | 对应配置 |
| --- | --- |
| `LANDLADY_NODE_ID` | `node_id` |
| `LANDLADY_DATA_DIR` | `data_dir` |
| `LANDLADY_RAFT_BIND` | `raft.bind_address` |
| `LANDLADY_RAFT_ADVERTISE` | `raft.advertise_address` |
| `LANDLADY_RAFT_BOOTSTRAP` | `raft.bootstrap`（`true` / `false`） |
| `LANDLADY_BOOTSTRAP_MEMBERS` | `raft.bootstrap_members` |
| `LANDLADY_API_LISTEN` | `api.listen_address` |
| `LANDLADY_API_TOKEN` | `api.token` |
| `LANDLADY_LOG_LEVEL` | `logging.level` |
| `LANDLADY_LOG_FORMAT` | `logging.format` |
| `LANDLADY_LOG_OUTPUT` | `logging.output` |

例如 PowerShell 中临时设置 token 后**在同一个终端**启动进程：

```powershell
$env:LANDLADY_API_TOKEN = "please-use-a-long-random-token"
.\bin\landlady.exe -config .\configs\config.yaml
```

Bash：

```bash
export LANDLADY_API_TOKEN='please-use-a-long-random-token'
./bin/landlady -config ./configs/config.yaml
```

要在已有配置上改某个值或只传命令行，可用例如：

```powershell
.\bin\landlady.exe -config .\configs\config.yaml -api-listen 127.0.0.1:9090 -log-level debug
.\bin\landlady.exe -config .\configs\node\node-4.yaml -node-id node-5 -data-dir .\data\node-5 -api-listen 127.0.0.1:8085 -raft-bind 127.0.0.1:7950 -raft-advertise 127.0.0.1:7950
```

可用的命令行开关有 `-config`、`-node-id`、`-data-dir`、`-raft-bind`、`-raft-advertise`、`-raft-bootstrap`、`-bootstrap-members`、`-api-listen`、`-log-level`、`-log-format`、`-version`。不要把真实 token 写进要提交的 YAML 或脚本，优先使用环境变量、被忽略的 `.env` 或部署平台的 Secret。

### 认证和网络

设置非空 `api.token`（或 `LANDLADY_API_TOKEN`）后，所有 `/api/v1/...` 请求必须带 `Authorization: Bearer <token>`；缺少或错误返回 `401`，token 比较是常量时间的。`/healthz` 和 `/readyz` 是给探测/编排器用的，不需要认证。

只监听回环地址时示例默认没有 token；如果 API 监听非回环地址却没有配置 token，程序会打印安全警告但**不会阻止启动**。HTTP API、Raft 传输和健康探测默认都是明文，没有内置 TLS、RBAC、速率限制或审计日志。需要跨主机或更大范围访问时，至少用防火墙限制 Raft 端口、用带 TLS 的反向代理保护 API，并只允许可信网络访问。详细请求示例、字段和所有错误码在 [docs/API.md](docs/API.md)。

### ggl 日志

[pkg/ggl](pkg/ggl/logger.go) 是项目自研的轻量日志封装：支持级别过滤、结构化键值、console/json 两种格式、stdout/stderr/文件输出和可选源码位置。Hashicorp Raft 的 `hclog` 输出也经适配器交给 ggl，所以不需要再配置一套 Raft 日志系统。容器里建议用 `json` 格式并输出到 stdout；项目不内置日志轮转，文件输出时需要自己用系统工具轮转。

### 优雅退出

程序注册了 `SIGINT`（终端 `Ctrl+C`）和 `SIGTERM`（容器/服务管理器停止时发送）。收到信号后会停止健康探测、在最多 10 秒内排空 HTTP 请求，然后停止 Raft（leader 会让出领导权）、关闭 FSM 和 BoltDB 文件，最后记录正常退出。`Stop-Process -Force`、`kill -9` 或容器被强制杀不会执行这段清理流程，但已提交的数据仍由 Raft 复制和 BoltDB 恢复保证。

## HTTP 管理接口速查

默认前缀是 `http://127.0.0.1:8080`；三节点示例分别是 8081、8082、8083。除 `healthz`、`readyz` 外，配置了 token 时都要带 `Authorization: Bearer <token>`。下表是常用接口，完整字段、状态码和错误示例见 **[docs/API.md](docs/API.md)**。

| 方法与路径 | 用途 | 备注 |
| --- | --- | --- |
| `GET /healthz` | 进程存活 | 始终 `200 {"status":"ok"}`，不代表集群能工作。 |
| `GET /readyz` | 是否已知道 leader | 知道则 `200 {"status":"ready","leader_id":"..."}`，否则 `503 {"status":"not_ready"}`。 |
| `GET /api/v1/cluster/leader` | 当前 leader | 没有 leader 时 `503 no_leader`。 |
| `GET /api/v1/cluster/status` | 本进程 Raft 诊断 | 角色、term、日志/应用/提交/快照索引等。 |
| `GET /api/v1/cluster/members` | 查看投票成员 | 可加 `?consistent=true`（要 leader）。 |
| `POST /api/v1/cluster/members` | 动态添加成员 | 体 `{"id":"node-4","raft_address":"127.0.0.1:7949"}`；仅 leader；新变更 `201`，幂等重试 `200`。 |
| `DELETE /api/v1/cluster/members/{id}` | 移除成员 | 仅 leader；不能删最后一个投票者。 |
| `POST /api/v1/cluster/snapshot` | 立即做一次快照 | 仅 leader；没有新日志可快照时返回 `409 nothing_to_snapshot`。 |
| `POST /api/v1/nodes` | 登记受管节点 | 成功 `201`，带 `Location`；仅 leader。 |
| `GET /api/v1/nodes` | 查看节点列表 | 可加 `consistent=true`、`status=unknown|healthy|unhealthy`、按名称精确筛选 `name=...`。 |
| `GET /api/v1/nodes/{id}` | 查看某个节点 | 可加 `consistent=true`。 |
| `PUT /api/v1/nodes/{id}` | 部分更新 | 体至少包含 `name`、`address`、`metadata`、`health_check` 之一；仅 leader。 |
| `DELETE /api/v1/nodes/{id}` | 从服务目录删除节点 | 仅 leader；不会移除 Raft 成员。 |

写请求和带 `consistent=true` 的请求必须到 leader；不再自动转发。JSON 写请求必须带 `Content-Type: application/json`，最大 1 MiB，未知字段会被拒绝。错误统一形如 `{"error":"...","code":"...","leader":{"id":"...","raft_address":"..."}}`，`leader` 只在需要提示时出现。

健康检查配置支持 `http`（默认）、`tcp` 和不探测的 `none`。HTTP 的默认目标是 `http://<节点 address>/healthz`，任意 2xx 视为成功；TCP 默认拨号 `<节点 address>`；显式设置 `target` 可以覆盖默认目标，HTTP 的 `target` 必须是完整的 `http://` 或 `https://` URL。`interval_seconds`、`timeout_seconds` 省略或为 0 时使用全局默认；显式值分别限制在 0～86400 和 0～300 秒。修改 `address` 或健康检查配置会清掉旧的探测结论并回到 `unknown`，只改名称或 metadata 则保留现有状态。

## 测试和 VSCode 工作流

### 运行测试

```powershell
gofmt -l .
go vet ./...
go test -count=1 ./...
.\scripts\smoke.ps1
```

Bash：

```bash
gofmt -l .
go vet ./...
go test -count=1 ./...
bash scripts/smoke.sh
```

`gofmt -l .` 正常应没有输出。单元/集成测试覆盖：

- FSM 命令应用、快照编码与恢复、损坏快照不会部分覆盖状态；
- 单节点快照与重启恢复、三节点复制与故障切换、动态成员变更和移除 leader；
- BoltDB 节点生命周期、原子整体替换、校验约束；
- HTTP/TCP 探针、仅 leader 调度、同一节点探测不重叠、健康结果经 Raft 复制；
- 管理 API 的 CRUD、认证、错误码、坏 JSON 和未知路由；
- 配置校验、环境变量覆盖、仓库示例是否可用，以及 ggl 的级别/格式/输出和 Raft 日志适配。

`scripts/smoke.ps1` 或 `scripts/smoke.sh` 会构建并启动**三个真实的 Landlady 进程**，执行真实 HTTP 请求，验证选主、登记与复制、快照、健康状态、强制终止 leader 后自动重选并继续写入、成员变更。它用 Go 的 E2E 构建标签隔离，正常情况下要跑约 8～20 秒，因此不包含在默认 `go test ./...` 中。也可以直接运行：

```powershell
go test -count=1 -tags=e2e ./tests/e2e -v -timeout 2m
```

在 Go 支持的 race 平台架构上（CI 的 Ubuntu amd64 就满足），安装 C 编译器后可以运行 `go test -race -count=1 ./...` 检查数据竞争；race 检测需要 CGO。`windows/386` 不支持 race，会报 `-race is not supported on windows/386`。普通 Windows 本地开发直接运行上面的 `go test -count=1 ./...` 即可，不要求安装 gcc。CI 执行 gofmt 检查、vet、带 race 的测试、E2E，并对 Bash 脚本做语法检查。E2E 测试失败时的清理日志可能打印被强制终止进程的 `exit status 1`，那不是测试断言本身。

### 用 VSCode

1. 用 VSCode 打开仓库根目录。首次打开时接受推荐扩展（Go 官方扩展），或者从扩展面板安装 `golang.go`。
2. 保存 `.go` 文件时按 `.vscode/settings.json` 自动 gofmt；测试运行按钮默认带 `-count=1`、超时 3 分钟，避免误用测试缓存。
3. 按 `Ctrl+Shift+B` 运行默认构建任务 `go build ./...`。在“终端 → 运行任务”（Terminal → Run Task）里还可以找到单元测试、vet 和 E2E 任务；集成测试与真实 E2E 是分开的。
4. 按 `F5` 使用 `Landlady: debug single node` 启动调试配置，它运行 `./cmd/landlady` 并读取 `configs/config.yaml`。可在 `internal/api`、`internal/consensus` 等位置打断点；中断调试使用顶部调试工具栏或 `Shift+F5`。
5. 如果 `bin\\landlady.exe` 被运行中的进程占用导致构建失败，先停掉该进程再构建；这是 Windows 的文件锁，不是 Go 编译错误。

## 上线前必读

Landlady 的目标是个人可独立维护的轻量控制面。以下是当前版本明确的设计边界，不应该被 README 里的“自动选主”“服务发现”等词掩盖：

- **登记需要客户端主动调用 API。** 没有 mDNS、Consul、Kubernetes informer 或 SDK 自动注册代理；服务发现就是查询受 Raft 复制的服务目录，不是 DNS 负载均衡。健康检查失败只更新状态，不会重启或摘除流量。
- **不是零停机保证。** 重新选主要耗时，写入可能超时；客户端必须处理到 follower 的 `not_leader`、网络错误和切换，用幂等重试和重新查询 leader。`POST /nodes` 重试可能得到 `409 node_already_exists`，说明第一次可能已经成功；删除重试可能得到 `404`，都应先查询真实状态。
- **不是跨机房/跨区域数据库。** 默认示例都在同一台机器，只能防止少数进程故障，不使用复制磁盘或虚拟机迁移，不适合要求跨区域强一致的场景。生产至少把 3 或 5 个成员放在不同故障域，并确保它们之间的 Raft 地址双向可达、延迟足够低。
- **安全边界有限。** 只有全局共享的 Bearer token 和进程级安全；无账号体系、细粒度授权、HTTP TLS、Raft TLS、密钥加密或速率限制。Raft 端口应只听内网；API 放 TLS 反向代理后面，限制来源，监控异常登录和请求。健康探测目标由登记 API 控制，拥有写权限的人可以让 leader 访问内网地址，因此不要把写权限开放给不可信用户。
- **持久化要成对备份。** 一致性备份最可靠的方式是停止单个节点后复制它的整个 `data_dir`（包括 `raft.db`、`fsm.db`、`snapshots/`）。运行中直接复制三个文件不是跨文件原子操作；不要把同一份数据目录给两个进程，也不要把一个节点的目录复制到另一个节点充当“副本”。其他多数派成员仍然在线时，按一台机器故障恢复；不要随意用过期备份同时覆盖多数派。
- **容量和运行成本。** 节点清单常驻内存并由快照重写，FSM 面向个人/小规模节点数量，不是数百万服务实例的目录；没有分页、搜索索引、压缩策略调优或大规模基准。日志包含 HTTP 访问日志和健康检查结果，量大时用日志采集、轮转和合适的级别。
- **可观测性有限。** 有 `/cluster/status`、健康消息和日志，但没有 Prometheus `/metrics`、Tracing、内置告警或可视化面板。健康检查依赖 leader 存活，外部仍需监控集群本身。

## 常见问题

**启动后 `state` 一直是 Candidate/Follower 或 `/readyz` 返回 503？**  
三节点要确认三个进程都启动、`bootstrap_members` 完全一致、Raft 地址可达，而且使用了各自独立的目录。单节点检查是不是以 `bootstrap: false` 启动了空目录。已有数据的旧集群不要重新设 bootstrap 或换节点 ID。

**为什么向某个端口写总是 503 `not_leader`？**  
写、删除、成员改动、快照和 `consistent=true` 只由 leader 处理。先 `GET /cluster/leader`，把请求发到该节点的 API 地址；错误体的 `leader.raft_address` 是 Raft 地址，不是 HTTP 端口，请用你的端口表或状态接口找到对应管理端口。

**登记的节点一直是 `unknown` 或马上 `unhealthy`？**  
检查 `health_check.type` 是否为 `none`；type 为 none 永远不探测。确认本进程是 leader、探测周期已到。HTTP 默认访问 `http://<address>/healthz`，你的服务路径不同就设置显式 `target`；返回任何 2xx 才算成功。Docker 中 `127.0.0.1` 是 leader 容器自己，要换成集群可达的服务名或 IP。还要检查失败原因 `health_message`、防火墙和目标服务日志。

**修改了 YAML 里的 `bootstrap_members`，为什么现有集群没多/少一个成员？**  
初始成员表只用于本地完全没有 Raft 状态时的 bootstrap，不会热更新现有集群。运行中请使用 `/api/v1/cluster/members` API；下次重启一个已有数据的成员时它也会继续使用 Raft 已持久化的配置。

**端口被占用 / 旧数据让示例行为不同？**  
确认没有之前的 Landlady 或演示服务仍在运行；`Get-NetTCPConnection -LocalPort 7946,8081,18081`（视需要改端口）可帮助排查。要从干净状态练习，停掉全部进程后备份/清理本项目生成的 `./data` 或对应 `./data/node-N`。清理数据会删除登记的节点和集群状态，不要对仍有用的部署这么做。

**Windows 下 `bash scripts/smoke.sh` 失败？**  
可直接使用 `.\scripts\smoke.ps1`。某些 Windows 的 `bash` 命令只是未安装发行版的 WSL 占位程序；确认在 Git Bash/WSL 中真的能运行 bash，CI 在 Ubuntu 上执行 Bash 版脚本。

**`go test -race` 报 CGO、gcc 或平台不支持？**  
race detector 需要 CGO 和 C 编译器，还需要 Go 支持 race 的操作系统与 CPU 架构；三者缺一不可。用 `go env GOOS GOARCH CGO_ENABLED` 查看当前环境。若报 `-race is not supported on windows/386`，这是平台限制，不是安装 gcc 就能解决；请改在受支持的环境或 CI 中运行。普通本地测试用 `go test -count=1 ./...`，不需要 race。

## 贡献与许可

这是一个个人独立开源项目，欢迎 issue、文档修正和小而清晰的 PR。提交前请至少运行 `gofmt -l .`、`go vet ./...` 和 `go test -count=1 ./...`；影响 Raft、存储或健康检查的改动请同时运行真实 E2E。不要提交 `bin/`、`data/`、`deployments/.env` 或任何 token。

项目使用 [MIT License](LICENSE)。也感谢 [`hashicorp/raft`](https://github.com/hashicorp/raft)、[`bbolt`](https://github.com/etcd-io/bbolt) 和 [`yaml.v3`](https://github.com/go-yaml/yaml) 这些成熟依赖，让项目可以把精力放在节点管理、健康检查、日志和错误的恢复流程上。

### 发布前改名（可选）

仓库暂时用短模块名 `landlady`，这样解压后不依赖任何远端地址就能在本地构建和测试。如果只是把代码推送到 GitHub 并让别人克隆后运行，可以不改名。

如果你之后要让其他 Go 项目通过 `go get github.com/<owner>/landlady` 引用它，或者要发布带版本号的 Go 模块，建议把模块名改成自己的仓库路径：

1. 在仓库根目录执行 `go mod edit -module=github.com/<你的 GitHub 用户名>/landlady`。
2. 在 VSCode 中打开“在文件中替换”，文件范围填 `*.go`，把导入前缀 `"landlady/` 全部替换为 `"github.com/<你的 GitHub 用户名>/landlady/`。不要改 README、配置文件或字符串里的普通文本。
3. 运行 `gofmt -w .`、`go mod tidy` 和 `go test -count=1 ./...`，确认构建和测试仍然通过。

`<owner>` 是占位符，替换时不要保留尖括号。改名不会改变任何运行行为，只影响 Go 如何找到模块和内部包。
>>>>>>> 227711a (feat: landlady raft service registry full source)
