# Landlady HTTP API

本文档对应仓库当前的 v0.1 实现。面向初学者的启动、集群和排障步骤在根目录的 [README](../README.md)；这里集中说明请求字段、响应、校验和错误码。

## 基本约定

- 管理接口基础地址默认为 `http://127.0.0.1:8080`。三节点示例的 HTTP 端口分别是 `8081`、`8082`、`8083`；Compose 示例从宿主机访问时也使用这三个端口。
- 请求/响应中的 JSON 字段名使用 snake_case。时间是 UTC 的 RFC 3339 字符串（通常带小数秒）。下表里的“省略”表示响应中可能没有这个字段。
- 除 `/healthz`、`/readyz` 外，如果启动时配置了非空 `api.token`（或 `LANDLADY_API_TOKEN`），所有 `/api/v1/...` 请求都必须带 `Authorization: Bearer <token>`。未配置 token 时整个 API 不要求认证。
- 写操作和带 `consistent=true` 的读取必须由 leader 处理。**API 不会代理或重定向到 leader**；请从 `/api/v1/cluster/leader` 或错误体里的 `leader` 提示确定是哪台 Raft 成员，再使用对应管理端口。
- 普通读取（不带 `consistent=true`）由收到请求的成员从本地状态机读取，可能比 leader 稍旧。`consistent=true` 使用 leader 的线性一致读屏障，牺牲延迟换取最新已提交结果；没有 leader 或该成员不是 leader 时会失败。
- 列表的 `nodes`、`members` 是数组，空时返回 `[]`，不是 `null`。

### 认证

```bash
curl -fsS -H "Authorization: Bearer $LANDLADY_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/cluster/status
```

缺少、格式错误或 token 不匹配时返回 `401`：

```json
{"error":"a valid bearer token is required","code":"unauthorized"}
```

同时带 `WWW-Authenticate: Bearer realm="landlady"`。token 是全局静态字符串，没有用户、角色或 token 过期机制；`/healthz`、`/readyz` 始终不需要认证。

## 错误与请求体限制

错误响应统一为：

```json
{
  "error": "human-readable message",
  "code": "machine_readable_code",
  "leader": {"id": "node-2", "raft_address": "127.0.0.1:7947"}
}
```

`leader` 只在后端能给出当前 leader 提示时出现（常见于 `not_leader`）；未知时省略。`error` 用于展示和排障，不要用它的完整文案做分支判断，`code` 才是稳定标识。

| HTTP 状态 | `code` | 典型原因 |
| ---: | --- | --- |
| 400 | `invalid_json` | 请求体不是恰好一个合法 JSON 对象、带未知字段或尾随内容。 |
| 400 | `invalid_query` | `consistent` 不是 `true`/`false`，或 `status` 不是允许的枚举。 |
| 400 | `invalid_node` | 节点 ID、名称、地址、metadata 或部分更新不满足规则。 |
| 400 | `invalid_health_check` | 健康检查类型、目标或时间参数非法。 |
| 400 | `invalid_member` | 成员 ID 或 Raft 地址不合法或冲突。 |
| 400 | `invalid_command` | Raft 命令自身校验失败，通常意味着调用内部接口的参数有误。 |
| 401 | `unauthorized` | 启用了 token，但请求没有有效 Bearer token。 |
| 404 | `not_found` | 未知路由。 |
| 404 | `node_not_found` | 服务目录里没有这个受管节点 ID。 |
| 404 | `member_not_found` | Raft 配置里没有这个成员 ID。 |
| 405 | `method_not_allowed` | 路径存在但方法不支持；响应带 `Allow` 头。 |
| 409 | `node_already_exists` | 登记时 ID 已被占用。 |
| 409 | `last_voter` | 试图移除最后一个投票成员，或让配置失去必要的投票者。 |
| 409 | `nothing_to_snapshot` | 要求立即快照，但自上次快照后没有新的已应用日志。 |
| 413 | `payload_too_large` | JSON 请求体超过 1 MiB。 |
| 415 | `unsupported_media_type` | 有请求体的写接口没有使用 `Content-Type: application/json`。 |
| 500 | `internal_error` | 未归类的内部故障；服务端日志中有更详细原因，响应不泄漏内部细节。 |
| 503 | `no_leader` | `/cluster/leader` 暂时不知道 leader。 |
| 503 | `not_leader` | 把写或强一致读取发给了 follower/candidate；能确定时附 `leader`。 |
| 503 | `unavailable` | 后端/存储暂时不可用或无法完成操作。 |

带 JSON 请求体的接口（`POST /cluster/members`、`POST /nodes`、`PUT /nodes/{id}`）要求 `Content-Type` 的媒体类型为 `application/json`；可带 `charset=utf-8`。请求体上限为 `1 MiB`（`1048576` 字节），解码器拒绝未知字段，并要求恰好一个顶层 JSON 对象，不能有空对象后的额外 JSON。`GET`、`DELETE` 或 `POST /cluster/snapshot` 不需要请求体，也不要求 Content-Type。

## 健康与就绪

### `GET /healthz`

进程存活探针，不需要认证，也不检查 Raft 多数派或存储状态。进程能处理 HTTP 时返回：

```json
{"status":"ok"}
```

### `GET /readyz`

不需要认证。它报告本进程是否知道一个 Raft leader，适合做启动/重启探针，不等价于“所有成员健康”或“可以提交写请求”。

就绪时 `200`：

```json
{"status":"ready","leader_id":"node-2"}
```

还不知道 leader 时 `503`：

```json
{"status":"not_ready"}
```

## 集群与 Raft

### `GET /api/v1/cluster/leader`

返回当前已知的 leader；这个响应的 `raft_address` 是 Raft 通信地址，**不是 HTTP 端口**。

```json
{"id":"node-2","raft_address":"127.0.0.1:7947"}
```

暂时不知道 leader 时返回 `503`、`code: "no_leader"`。选主期间短暂出现这个状态是正常的，稍后重试并观察 `/readyz` 的状态。

### `GET /api/v1/cluster/status`

只读本地 Raft 实例的诊断快照，不要求请求到 leader。HTTP `200` 的字段：

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | string | 本 Raft 成员 ID，即配置的 `node_id`。 |
| `state` | string | Hashicorp Raft 的本地状态，如 `Leader`、`Follower`、`Candidate`。 |
| `is_leader` | boolean | 本成员当前是否认为自己是 leader。 |
| `leader_id` | string，省略 | 当前已知 leader 的 ID；无 leader 时无此字段。 |
| `leader_raft_address` | string，省略 | 当前已知 leader 的 Raft 地址。 |
| `raft_address` | string | 本成员的 Raft 地址。 |
| `term` | integer | 当前 Raft 任期。新 leader 当选后通常增大。 |
| `last_log_index` / `last_log_term` | integer | 本成员最后一条日志的索引和任期。 |
| `commit_index` | integer | 已提交到的日志索引。 |
| `applied_index` | integer | 已应用到本地 FSM 的日志索引。 |
| `last_snapshot_index` / `last_snapshot_term` | integer | 本成员最后一份快照覆盖的日志索引和任期。 |

示例（数值仅作示意）：

```json
{
  "id": "node-2",
  "state": "Leader",
  "is_leader": true,
  "leader_id": "node-2",
  "leader_raft_address": "127.0.0.1:7947",
  "raft_address": "127.0.0.1:7947",
  "term": 3,
  "last_log_index": 26,
  "last_log_term": 3,
  "commit_index": 26,
  "applied_index": 26,
  "last_snapshot_index": 12,
  "last_snapshot_term": 2
}
```

这是诊断观察值，不是同一时刻对全集群的原子快照；成员之间的 index 短暂不同是正常的。

### `GET /api/v1/cluster/members`

返回 Raft 的成员配置，而不是 `/nodes` 服务目录。可选查询参数：

- `consistent=true`：要求 leader 做线性一致读；默认 `false`。

```json
{
  "members": [
    {"id":"node-1","raft_address":"127.0.0.1:7946","suffrage":"Voter","is_leader":false},
    {"id":"node-2","raft_address":"127.0.0.1:7947","suffrage":"Voter","is_leader":true},
    {"id":"node-3","raft_address":"127.0.0.1:7948","suffrage":"Voter","is_leader":false}
  ],
  "count": 3,
  "consistent": false
}
```

`suffrage` 是 Raft 的投票权状态，通常为 `Voter`，Hashicorp Raft 也定义 `Nonvoter`/`Staging`；`is_leader` 标记当前 leader。`count` 是返回列表长度，`consistent` 回显请求的模式。

### `POST /api/v1/cluster/members`

仅在 leader 上调用。把一个已经在运行、可以访问的 Raft 进程加入投票配置（`AddVoter`）。

```http
POST /api/v1/cluster/members
Content-Type: application/json

{"id":"node-4","raft_address":"127.0.0.1:7949"}
```

- `id` 必填，不能与现有成员使用同一个 ID 却给出不同地址。
- `raft_address` 必填，是该进程监听并可被集群访问的 `host:port`，不是它的 HTTP API 地址。
- 新节点通常是独立、干净的数据目录，配置 `raft.bootstrap: false` 后以普通进程启动，再调用本接口。推荐成员一起加入并让它尽快追上，避免直接添加无法连接的成员。
- 第一次改变配置返回 `201` 和 `"changed": true`；同样的已存在成员重试返回 `200` 和 `"changed": false`，可用于安全的幂等重试。

```json
{
  "member": {
    "id": "node-4",
    "raft_address": "127.0.0.1:7949",
    "suffrage": "Voter",
    "is_leader": false
  },
  "changed": true
}
```

添加成功后，新节点可能还在追赶日志/安装快照，`/readyz` 稍后才变 ready。扩容或缩容是集群配置变更，请串行操作，不要并发加入/移除多个成员。

### `DELETE /api/v1/cluster/members/{id}`

仅在 leader 上调用。`id` 是 Raft 成员 ID，不是节点目录里的受管节点 ID。成功返回 `200`：

```json
{
  "removed": {
    "id": "node-4",
    "raft_address": "127.0.0.1:7949",
    "suffrage": "Voter",
    "is_leader": false
  }
}
```

成功后先确认剩余集群有 leader 和多数派，再停止被移除进程。**只停止进程不会自动从 Raft 配置里移除成员**。移除当前 leader 自身是允许的（前提是仍有其他投票者），随后的选主是异步的；不允许移除最后一个投票者，返回 `409 last_voter`。删除不存在的成员返回 `404 member_not_found`。

移除 Raft 成员不会删除同 ID 的受管节点记录，反之亦然。

### `POST /api/v1/cluster/snapshot`

仅在 leader 上调用，要求 Raft 立即制作一份快照。无请求体。成功返回：

```json
{"status":"ok"}
```

如果自上次快照后没有新的已应用日志，返回 `409`、`code: "nothing_to_snapshot"`。手工快照与自动快照使用相同机制：FSM 序列化服务目录到 `snapshots/`，随后 Raft 可以压缩旧日志。HTTP 调用会等待本次 `Snapshot` Future 返回；成功表示 leader 完成了这次触发，不代表所有成员都在同一时刻完成了各自的快照和磁盘清理。

## Nodes

### 受管节点对象

`Node` 表示服务目录中的一条业务实例记录。字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | string | 受管节点的唯一 ID，创建后不可修改。 |
| `name` | string | 展示名，用于列表的 `name` 筛选。 |
| `address` | string | 业务实例的 `host:port`。 |
| `metadata` | object（string → string），可能省略 | 自定义标签/说明，如环境、负责人。空时可能不输出。 |
| `health_check` | object | 该记录的探测配置，见下表。 |
| `status` | string | `unknown`、`healthy` 或 `unhealthy`，**只由探测结果更新**，不能由客户端写入。 |
| `consecutive_failures` | integer | 连续失败的探测次数；成功归零。 |
| `health_message` | string，可能省略 | 成功时为 `ok`；失败时为错误描述（过长会截断到 1024 字节）。 |
| `last_checked_at` | RFC 3339 string，可能省略 | 最近一次记录结果的探测开始时间；注册后尚未探测时省略。 |
| `registered_at` | RFC 3339 string | 创建记录的时间。 |
| `updated_at` | RFC 3339 string | 最近一次记录修改/健康结果应用的时间。 |

`health_check` 字段：

| 字段 | 类型 | 默认/校验 |
| --- | --- | --- |
| `type` | string | `http`、`tcp` 或 `none`；省略或空字符串会规范化为 `http`，输入会去空白并转小写。 |
| `target` | string，可能省略 | 探针目标。`none` 会清空它；`http` 省略时由 `Node.address` 推导出 `http://<address>/healthz`；`tcp` 省略时使用 `<address>`。 |
| `interval_seconds` | integer，可能省略 | `0`（或省略）采用 `health.default_interval`，显式值允许 0～86400；正整数表示每个节点的探测周期（秒）。 |
| `timeout_seconds` | integer，可能省略 | `0`（或省略）采用 `health.default_timeout`，显式值允许 0～300；超时单位秒。 |

合法 HTTP `target` 必须是带 host 的绝对 `http://` 或 `https://` URL；合法 TCP `target` 必须是带非空 host、端口 1～65535 的 `host:port`。合法输入规范化后 `type` 不会是空字符串，`none` 的 `target` 会被丢弃，默认值 0 的整数字段可能因 `omitempty` 而不显示。

一个已经成功探测的节点示例：

```json
{
  "id": "orders-api-1",
  "name": "orders-api",
  "address": "127.0.0.1:18081",
  "metadata": {"env": "dev", "owner": "demo"},
  "health_check": {
    "type": "http",
    "target": "http://127.0.0.1:18081/healthz",
    "interval_seconds": 2,
    "timeout_seconds": 1
  },
  "status": "healthy",
  "consecutive_failures": 0,
  "health_message": "ok",
  "last_checked_at": "2026-01-02T03:04:05.123Z",
  "registered_at": "2026-01-02T03:04:00Z",
  "updated_at": "2026-01-02T03:04:05.123Z"
}
```

时间戳只是示意，实际值来自服务端 UTC 时钟。

### `POST /api/v1/nodes`

仅在 leader 上登记一个受管节点；成功返回 `201` 和完整的 `Node`，同时带 `Location: /api/v1/nodes/{id}`。请求体：

```json
{
  "id": "orders-api-1",
  "name": "orders-api",
  "address": "127.0.0.1:18081",
  "metadata": {"env": "dev", "owner": "demo"},
  "health_check": {
    "type": "http",
    "target": "http://127.0.0.1:18081/healthz",
    "interval_seconds": 2,
    "timeout_seconds": 1
  }
}
```

- `id`、`name`、`address` 必填。`metadata`、`health_check` 可省略；省略 `health_check` 等价于默认 `http`、默认周期/超时、目标从 `address` 推导。
- `id` 必须以 ASCII 字母或数字开头，只能包含字母、数字、`.`、`_`、`-`，长度为 1～64；正则：`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`。
- `name` 去掉首尾空白后长度必须为 1～128 字节（实现按字节计数，中文会占多个字节）。
- `address` 必须是显式 `host:port`，host 非空，端口为十进制整数 1～65535；不要带 `http://`。
- `metadata` 最多 32 对；每个 key 为 1～64 字节且不能全是空白（key 不做 trim），每个 value 最多 1024 字节。
- 不要提交 `status`、`consecutive_failures`、时间戳或 `registered_at` 等服务端字段：它们是未知 JSON 字段，会被拒绝并返回 `invalid_json`。
- 同一 `id` 已存在返回 `409 node_already_exists`。提交成功不等于节点健康；它初始是 `unknown`，要等 leader 的下一次到期探测。

### `GET /api/v1/nodes`

返回 `200`：

```json
{
  "nodes": [
    {
      "id": "orders-api-1",
      "name": "orders-api",
      "address": "127.0.0.1:18081",
      "health_check": {"type": "http"},
      "status": "healthy",
      "consecutive_failures": 0,
      "health_message": "ok",
      "last_checked_at": "2026-01-02T03:04:05.123Z",
      "registered_at": "2026-01-02T03:04:00Z",
      "updated_at": "2026-01-02T03:04:05.123Z"
    }
  ],
  "count": 1,
  "consistent": false
}
```

查询参数可组合：

| 参数 | 规则 |
| --- | --- |
| `consistent` | `true` 要求 leader 强一致读，`false`/省略为本地读；其他值 `400 invalid_query`。 |
| `status` | 只返回指定状态：`unknown`、`healthy` 或 `unhealthy`；大小写和首尾空白会规范化；其他值 `400 invalid_query`。 |
| `name` | 按展示名做**完整**、不区分大小写的匹配（不是子串搜索），输入首尾空白会 trim；为空等于不筛选。 |

`count` 是筛选后的数量，`consistent` 回显模式。需要模糊搜索、分页或排序时请在客户端处理当前列表，本版本没有这些服务端参数。

### `GET /api/v1/nodes/{id}`

返回 `200` 的单个 `Node`。可选 `consistent=true`，其他值 `400 invalid_query`；没有该 ID 返回 `404 node_not_found`。`id` 是创建时的受管节点 ID，区分大小写。

### `PUT /api/v1/nodes/{id}`

仅在 leader 上、对一个已存在的受管节点做**部分更新**；`id` 本身不可修改。至少提供以下字段之一，成功返回 `200` 和新 `Node`：

```json
{
  "name": "orders-api-renamed",
  "metadata": {"env": "staging"},
  "health_check": {
    "type": "tcp",
    "target": "127.0.0.1:18081",
    "interval_seconds": 5,
    "timeout_seconds": 2
  }
}
```

- 省略的字段不变；空对象 `{}` 或只含未知字段/`id` 的请求返回 `400 invalid_node` 或 `invalid_json`。
- `metadata` 是整体替换：`{"metadata":{}}` 会清空 metadata（响应可能不再显示这个字段）。要保留旧键需要显式一起提交。
- `health_check` 也是整体替换，不是深合并：更新时若省略 `type` 会按 `http` 处理，省略的秒数回到全局默认；需要保留的配置请一起提交。可用 `{"type":"none"}` 停止该节点的探测。
- 如果新的 `address` 与旧值不同，或新 `health_check`（规范化后）与旧值不同，旧的健康结论失效：`status` 重置为 `unknown`，`consecutive_failures` 清为 0，`health_message`、`last_checked_at` 被清空。只修改 `name`/`metadata` 或提交与原来完全相同的地址/健康配置则保留健康状态。
- 仍会完整校验最终记录；名称、地址、metadata 的规则与登记相同。节点不存在返回 `404 node_not_found`，非法健康配置返回 `400 invalid_health_check`。

### `DELETE /api/v1/nodes/{id}`

仅在 leader 上从服务目录删除记录；不需要请求体。成功 `200` 返回被删除的 `Node`；不存在返回 `404 node_not_found`。它不影响 Raft 投票成员配置，也不会停止任何业务进程。

## 健康检查如何改变状态

1. 只有当前 leader 运行自动探测调度；follower 上的 `unknown`/旧状态可能直到收到复制或新 leader 探测前保持不变。
2. 探测按每个节点有效的 `interval_seconds` / `timeout_seconds` 调度，全局扫描周期 `health.sweep_interval`，最多并行 `health.max_concurrent_checks` 个；同一节点同一时刻至多一个在途探测，慢目标不会堆积无限 goroutine。
3. HTTP 探针使用 Go 的 HTTP 客户端，默认会跟随重定向（有限次数），最终响应为任意 `2xx` 才算成功；最终 `3xx`、`4xx`、`5xx`、连接错误和超时为失败。HTTPS 目标会走 Go 的证书校验，不信任的证书不会被当作成功。TCP 能成功建立连接为成功，随后关闭连接；它不代表业务协议真的可用。
4. 每个结果作为 Raft 命令复制到所有成员并应用到节点记录。单次**成功**把状态置为 `healthy`、失败计数归零、消息置为 `ok`。单次**失败**立即把状态置为 `unhealthy`、`consecutive_failures` 加一，并写入错误消息（最多保留 1024 字节）。没有额外的重试或“失败 N 次才标记”阈值。
5. 探测时间取开始时刻并转 UTC。结果提交时若发现探测开始早于当前记录的 `registered_at`，旧报告不会覆盖新登记记录；取消中的探测不会主动上报“失败”。
6. `type: "none"` 不探测，也不会自动改变状态或增加失败次数。

健康检查状态是一种观测，不是调度决策。Landlady 不会因为 `unhealthy` 自动重启进程、摘除负载均衡后端或删除节点。

## 一个完整的请求示例

以下 Bash 片段假设 leader 的 HTTP 地址是 `127.0.0.1:8080`，并且服务端设置了与 `$LANDLADY_API_TOKEN` 相同的 token。若服务端未启用认证，删掉 `-H` 那一行即可。

```bash
BASE=http://127.0.0.1:8080
AUTH="Authorization: Bearer $LANDLADY_API_TOKEN"

curl -fsS -H "$AUTH" -H 'Content-Type: application/json' \
  -X POST "$BASE/api/v1/nodes" \
  -d '{"id":"orders-api-1","name":"orders-api","address":"127.0.0.1:18081","health_check":{"type":"none"}}'

curl -fsS -H "$AUTH" -H 'Content-Type: application/json' \
  -X PUT "$BASE/api/v1/nodes/orders-api-1" \
  -d '{"metadata":{"owner":"team-a"},"health_check":{"type":"tcp","interval_seconds":3,"timeout_seconds":1}}'

curl -fsS -H "$AUTH" "$BASE/api/v1/nodes?status=unhealthy&consistent=true"
curl -fsS -H "$AUTH" -X DELETE "$BASE/api/v1/nodes/orders-api-1"

curl -fsS -H "$AUTH" -X POST "$BASE/api/v1/cluster/snapshot"
```

如果 `curl` 没有 `-f`，非 2xx 时会正常打印服务端的 JSON 错误体；排查 `not_leader`/校验失败时建议暂时去掉 `-f` 查看 `code` 和 `message`。不要在脚本中把 HTTP 200 当作业务成功的唯一条件，检查 JSON 字段并处理 3xx/5xx 重试。
