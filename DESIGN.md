# duckdb-objserver 设计文档

## 1. 背景与目标

`duckdb-objserver` 旨在将嵌入式分析数据库 DuckDB 封装为一个运行在 Kubernetes 上的单节点持久化服务：

- **持久化存储层**：Server 侧通过 DuckDB 社区扩展 `duckdb_object_storage`（基于 SlateDB + OpenDAL）将原生 DuckDB 数据库文件（含 WAL 与 Checkpoint）直接写入 S3 兼容的对象存储，**无需依赖本地磁盘或 K8s PVC** 即可实现数据持久化。
- **通信与查询层**：Client 与 Server 之间通过 DuckDB 官方 `quack` 远程协议（HTTP/HTTPS + `application/duckdb` 二进制序列化）进行通信与 SQL 查询。
- **部署形态**：Server 以 Kubernetes **单 Pod `Deployment`**（`replicas: 1`）运行，并通过 Kubernetes `Service` 暴露统一访问 Endpoint。
- **多客户端接入**：支持任意数量的 Client（CLI、应用进程、脚本等）并发连接、查询和写入同一个 Server。

### 非目标（当前阶段）
- 不支持多写节点（Multi-Writer）水平扩展：`duckdb_object_storage` 底层基于 SlateDB，严格要求**单写入者（Single Writer）**。
- 不实现自定义二进制 RPC 协议或重写 SQL 引擎，完全复用 `quack` 协议与 DuckDB 原生能力。

---

## 2. 整体架构

```text
+-------------------+   +-------------------+   +-------------------+
|     Client #1     |   |     Client #2     |   |     Client #N     |
| (DuckDB + quack)  |   | (DuckDB + quack)  |   | (DuckDB + quack)  |
+---------+---------+   +---------+---------+   +---------+---------+
          |                       |                       |
          +-----------------------+-----------------------+
                                  |
                     quack:duckdb-objserver:9494 (HTTP)
                                  v
                 +---------------------------------+
                 |     K8s Service (ClusterIP)     |  Endpoint: duckdb-objserver.<ns>.svc.cluster.local:9494
                 +----------------+----------------+
                                  |
                                  v
+-------------------------------------------------------------------+
| K8s Deployment (replicas: 1, strategy: Recreate)                  |
|                                                                   |
|  +-------------------------------------------------------------+  |
|  | Pod: duckdb-objserver                                       |  |
|  |                                                             |  |
|  |  +-------------------------------------------------------+  |  |
|  |  | Server Wrapper (信号处理 / 初始化 SQL / 健康检查)        |  |  |
|  |  +---------------------------+---------------------------+  |  |
|  |                              |                              |  |
|  |  +---------------------------v---------------------------+  |  |
|  |  | DuckDB Instance                                       |  |  |
|  |  |  - Extension: quack (监听 0.0.0.0:9494)                 |  |  |
|  |  |  - Extension: duckdb_object_storage (duckdb_objfs://) |  |  |
|  |  |  - Extension: cache_httpfs (S3 Secret 管理)            |  |  |
|  |  |  - Extension: observefs (Filesystem I/O 可观测性)      |  |  |
|  |  |  - Foyer In-Memory Cache (Data + SST Metadata)        |  |  |
|  |  +---------------------------+---------------------------+  |  |
|  |                              |                              |  |
|  |  +---------------------------v---------------------------+  |  |
|  |  | Local emptyDir (临时 spill 目录 + 可选持久化 SST Cache) |  |  |
|  |  +-------------------------------------------------------+  |  |
|  +-------------------------------------------------------------+  |
+----------------------------------+--------------------------------+
                                   |
                        S3 API (OpenDAL / SlateDB)
                                   v
                 +---------------------------------+
                 |  Object Storage (S3 / MinIO)    |
                 |  s3://<bucket>/<prefix>/        |
                 |  (Manifest, SSTs, WAL, DB)      |
                 +---------------------------------+
```

### 核心组件职责

| 组件 | 职责 |
| --- | --- |
| **DuckDB Server Pod** | 加载 `duckdb_object_storage`、`cache_httpfs`、`observefs`、`quack` 扩展；挂载 `duckdb_objfs://<db>.db`；启动 `quack_serve` 处理远程 SQL 请求；响应 `SIGTERM` 执行优雅刷盘与退出。 |
| **K8s Service** | 类型为 `ClusterIP`，为单 Pod 提供稳定的集群内 DNS（`duckdb-objserver.<ns>.svc.cluster.local:9494`）与转发。 |
| **Object Storage** | 唯一持久化真相源（Source of Truth），存放 SlateDB 的 Manifest、SST 数据块及 DuckDB WAL/Checkpoint。 |
| **Clients (1..N)** | 任意数量的 DuckDB 实例或客户端应用，通过 `quack` 扩展连接 Service Endpoint 执行查询与写入。 |

---

## 3. 存储层设计 (`duckdb_object_storage`)

### 3.1 扩展与初始化顺序

`duckdb_object_storage` 的配置项在**首次访问 `duckdb_objfs://` 时读取并锁定**，后续修改会报错。因此 Server 启动时必须严格按以下顺序初始化：

```sql
-- 1. 加载扩展（镜像构建时预安装，运行时直接 LOAD）
LOAD cache_httpfs;
LOAD duckdb_object_storage;
LOAD observefs;
LOAD quack;

-- 2. 配置 S3 Secret（由 CLI 参数 / 配置文件生成，或生产 AWS 环境使用 credential_chain）
CREATE OR REPLACE SECRET duckdb_objfs_s3 (
    TYPE S3,
    PROVIDER CONFIG,            -- 生产 AWS 环境也可使用 credential_chain
    KEY_ID '<s3_access_key_id>',
    SECRET '<s3_secret_access_key>',
    REGION '<s3_region>',
    -- MinIO / 自定义 S3 兼容存储时启用以下字段：
    -- ENDPOINT 'minio:9000',
    -- USE_SSL false,
    -- URL_STYLE 'path',
    SCOPE 's3://<bucket>/<prefix>'
);

-- 3. 配置 duckdb_objfs 参数（必须在 ATTACH 之前）
SET duckdb_objfs_backend = 's3';          -- 支持 's3' | 'local' | 'memory'
SET duckdb_objfs_bucket  = '<bucket>';
SET duckdb_objfs_root    = '<prefix>';

-- 缓存配置（按 Pod 内存预算调整）
SET duckdb_objfs_memory_cache_size   = 536870912;  -- 512 MiB
SET duckdb_objfs_metadata_cache_size = 134217728;  -- 128 MiB
-- 可选：使用本地 emptyDir 作为持久化 SST 缓存
-- SET duckdb_objfs_persistent_cache_path = '/var/cache/duckdb-objfs';
-- SET duckdb_objfs_persistent_cache_size = 17179869184; -- 16 GiB

-- DuckDB 自身资源限制
SET memory_limit = '2GB';
SET temp_directory = '/tmp/duckdb-spill';

-- 4. 挂载对象存储上的数据库并设为默认库
ATTACH 'duckdb_objfs://main.db' AS objdb;
USE objdb;
```

### 3.2 单写入者约束（Single Writer & Manifest Fencing）

`duckdb_object_storage` 不提供分布式文件锁，而是通过 **SlateDB Manifest Fencing** 保证底层数据一致性：
- 如果同时启动了第二个以读写模式挂载同一 `duckdb_objfs://` 路径的进程，新进程会推进 Manifest 的 Writer Epoch 并接管写入权；
- 旧进程不会在启动时报错，而是在下一次 Flush 或 `CHECKPOINT` 时触发 I/O 错误。

因此必须在架构和部署层严格保证**同一时刻最多只有一个 Server Pod 处于运行态**（详见第 6.1 节的 `Recreate` 策略）。

### 3.3 内存预算与缓存规划

> **关键注意事项**：SlateDB 的 Foyer 内存缓存（`duckdb_objfs_memory_cache_size` + `duckdb_objfs_metadata_cache_size`）与 DuckDB 的 `memory_limit` 是**相互独立**的。

Pod 内存配额建议按如下公式规划，避免被 Kubernetes OOMKill：

```text
Pod Memory Limit >= DuckDB memory_limit
                  + duckdb_objfs_memory_cache_size
                  + duckdb_objfs_metadata_cache_size
                  + 系统/扩展/并发连接开销 (预留 25% ~ 30%)
```

示例（4 GiB Pod）：
- `memory_limit`: `2GB`
- `duckdb_objfs_memory_cache_size`: `512 MiB`
- `duckdb_objfs_metadata_cache_size`: `128 MiB`
- 预留缓冲：`~1.3 GiB`

### 3.4 Checkpoint 与持久性

- 正常写入期间，DuckDB 会将变更写入 `duckdb_objfs://` 下的 `.wal` 文件，并在达到阈值时自动触发 Checkpoint。
- Server 需支持：
  1. **定时 Checkpoint**（可选，如后台定期或在低峰期执行 `CHECKPOINT objdb;`），控制 WAL 体积并缩短 Pod 重启恢复时间。
  2. **停机前 Checkpoint**：收到 `SIGTERM` 后停止接收新请求并执行 `CHECKPOINT objdb;`，确保退出前所有已提交数据均落盘至对象存储。

---

## 4. 通信协议与安全设计 (`quack`)

### 4.1 协议特性

DuckDB `quack` 扩展将 DuckDB 实例变为 HTTP-based Client/Server：
- **传输层**：标准 HTTP/HTTPS，默认端口 `9494`，URI Scheme 为 `quack:host:port`。
- **序列化**：`application/duckdb` 内部二进制格式，无损保留复杂类型（Struct、List、Decimal、Interval 等），单次查询仅需一次 RTT，大结果集通过 `FETCH` 流式分块拉取。
- **状态管理**：服务端维护 `quack_connection_id` 会话状态，依赖 HTTP Keep-Alive。

### 4.2 Server 启动配置

```sql
CALL quack_serve(
    'quack:0.0.0.0:9494',
    allow_other_hostname = true,
    token = '<quack_auth_token>',
    disable_ssl = true   -- 仅集群内通过 ClusterIP 访问，无需自建 TLS 代理
);
```

### 4.3 集群内网络暴露方案（ClusterIP）

所有 Client 与 Server 均部署在同一个 Kubernetes 集群内部：
- **Service 类型**：固定使用 `ClusterIP`，不对外暴露公网端口或 `Ingress`。
- **传输加密**：Server 监听 `0.0.0.0:9494` 并配置 `disable_ssl = true`；如集群本身启用了 Istio/Linkerd 等 Service Mesh，节点间通信会自动获得透明 mTLS，无需额外配置。
- **Client 连接注意事项**：`quack` 客户端对非 `localhost` 地址默认假设使用 HTTPS，因此集群内 Client 连接 `ClusterIP` Service 时需显式指定 `DISABLE_SSL true`（或配置对应的 `quack` Secret）。

### 4.4 认证与授权（AuthN / AuthZ）

- **认证（AuthN）**：默认使用 `quack_check_token`，通过 K8s `Secret` 注入强随机 `QUACK_AUTH_TOKEN`（至少 32 字符）。
- **授权（AuthZ）**：默认 `quack_nop_authorization` 允许全部 SQL。后续如需区分只读/读写客户端，或禁止危险操作（如 `quack_stop`、`ATTACH` 本地文件），可通过配置 `quack_authentication_function` 与 `quack_authorization_function` 自定义 SQL Macro 钩子实现。

---

## 5. Client 接入设计

任意数量的 Client 均可通过加载 `quack` 扩展访问同一个 Server Endpoint。

### 5.1 三种接入方式

1. **全会话路由（推荐，交互式 / 应用查询）**
   ```sql
   LOAD quack;
   ATTACH 'quack:duckdb-objserver.default.svc.cluster.local:9494' AS remote (
       TOKEN '<token>',
       DISABLE_SSL true
   );
   CONNECT remote;

   -- 之后所有 SQL 直接在 Server 端执行
   SELECT count(*) FROM objdb.events;
   ```

2. **Catalog 挂载（适合本地数据与远端数据联合查询）**
   ```sql
   LOAD quack;
   ATTACH 'quack:duckdb-objserver.default.svc.cluster.local:9494' AS remote (
       TOKEN '<token>',
       DISABLE_SSL true
   );

   SELECT * FROM remote.objdb.events e
   JOIN read_parquet('./local_dim.parquet') d ON e.id = d.id;
   ```

3. **无状态单次查询（适合脚本 / 短任务）**
   ```sql
   SELECT * FROM quack_query(
       'quack:duckdb-objserver.default.svc.cluster.local:9494',
       'SELECT now()',
       token := '<token>',
       disable_ssl := true
   );
   ```

### 5.2 多客户端并发模型与注意事项

- **并发读**：多个 Client 可完全并发读取，由 Server 端 DuckDB 线程池统一调度。
- **并发写**：所有 Client 的写入都在单一 DuckDB 实例内执行，遵循 DuckDB 原生 MVCC 与乐观并发控制（OCC）：
  - 对不同表或追加写入（`INSERT`）并发友好；
  - 对同一行数据的并发 `UPDATE`/`DELETE` 可能触发写冲突（Transaction Conflict），Client 侧应实现幂等重试逻辑。
- **连接断线重连**：当 Server Pod 因滚动升级（`Recreate`）或故障重启时，Client 会有数秒至数十秒的短暂不可用窗口。Client 封装层应支持指数退避重连（Exponential Backoff）。

---

## 6. Kubernetes 部署设计

### 6.1 Deployment 关键策略

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: duckdb-objserver
spec:
  replicas: 1
  strategy:
    type: Recreate   # 必须为 Recreate！严禁使用默认 RollingUpdate
  selector:
    matchLabels:
      app: duckdb-objserver
  template:
    metadata:
      labels:
        app: duckdb-objserver
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: duckdb-server
          image: duckdb-objserver:latest
          args:
            - "--config"
            - "/etc/duckdb-objserver/config.toml"
            - "--quack-token-file"
            - "/var/run/secrets/duckdb-objserver/quack_token"
          ports:
            - name: quack
              containerPort: 9494
              protocol: TCP
          resources:
            requests:
              cpu: "1"
              memory: "2Gi"
            limits:
              cpu: "4"
              memory: "4Gi"
          volumeMounts:
            - name: config
              mountPath: /etc/duckdb-objserver
              readOnly: true
            - name: secrets
              mountPath: /var/run/secrets/duckdb-objserver
              readOnly: true
            - name: tmp-spill
              mountPath: /tmp/duckdb-spill
            - name: sst-cache
              mountPath: /var/cache/duckdb-objfs
          startupProbe:
            tcpSocket:
              port: quack
            failureThreshold: 30
            periodSeconds: 2
          readinessProbe:
            tcpSocket:
              port: quack
            periodSeconds: 5
            timeoutSeconds: 2
          livenessProbe:
            tcpSocket:
              port: quack
            periodSeconds: 15
            timeoutSeconds: 3
      volumes:
        - name: config
          configMap:
            name: duckdb-objserver-config
        - name: secrets
          secret:
            secretName: duckdb-objserver-secret
        - name: tmp-spill
          emptyDir: {}
        - name: sst-cache
          emptyDir:
            sizeLimit: 16Gi
```

> **为什么必须使用 `strategy.type: Recreate`？**
> K8s `Deployment` 默认策略为 `RollingUpdate`（`maxSurge: 25%`），在 `replicas: 1` 时会先拉起新 Pod，待新 Pod Ready 后再销毁旧 Pod。这会导致两个 Pod 同时以读写模式 `ATTACH` 同一份 `duckdb_objfs://` 数据，触发 SlateDB Manifest Fencing，导致旧 Pod 写失败甚至正在执行的事务中断。`Recreate` 保证先彻底终止旧 Pod（含 `CHECKPOINT`），再启动新 Pod。

### 6.2 Service 定义

```yaml
apiVersion: v1
kind: Service
metadata:
  name: duckdb-objserver
spec:
  type: ClusterIP
  selector:
    app: duckdb-objserver
  ports:
    - name: quack
      port: 9494
      targetPort: quack
      protocol: TCP
```

### 6.3 优雅停机（Graceful Shutdown）

Server 容器需通过轻量包装进程（如 Python 或 Go/C++ Entrypoint）托管 DuckDB 实例，正确处理 PID 1 信号：

1. 收到 `SIGTERM` / `SIGINT`；
2. 触发 Readiness Probe 失败（或依赖 K8s 在发 `SIGTERM` 时同步摘除 Service Endpoint）；
3. 调用 `CALL quack_stop('quack:0.0.0.0:9494');` 停止接收新连接；
4. 执行 `CHECKPOINT objdb;` 将内存与 WAL 变更完整落盘至对象存储；
5. 关闭 DuckDB 连接并以退出码 `0` 退出。

`terminationGracePeriodSeconds` 设为 `60`（可根据数据量与 Checkpoint 耗时调大）。

---

## 7. Server 进程封装与项目结构（Rust + DuckDB v2.0.1）

### 7.1 技术栈与版本锁定

- **实现语言**：全栈 **Rust**（Cargo Workspace，统一管理 `server`、`client` 及共享配置/测试）。
- **DuckDB 运行方式**：直接调用系统预装的 **`duckdb` CLI 二进制（`v2.0.1`）**，**不依赖 `duckdb-rs` 绑定库**。
  - 避免 `duckdb-rs` 与 DuckDB 最新版本 `v2.0.1` 的版本滞后与漫长 C++ 编译；
  - 100% 兼容官方 `quack` 与社区扩展（`duckdb_object_storage`、`cache_httpfs`、`observefs`、`duck_schema`）的原生 ABI。
- **配置方式**：所有参数统一通过 **CLI Arguments -> Config Struct**（`clap` 解析，支持 `--config <path.toml>` 配置文件及 CLI 标志覆盖，敏感凭证支持 `--*-file` 挂卷读取），不依赖环境变量。

### 7.2 镜像构建与扩展预装

为避免 Pod 启动时依赖公网下载扩展（导致冷启动慢或在隔离环境失败），应在 `Dockerfile` 构建阶段安装 DuckDB `v2.0.1` 二进制并提前安装所有扩展：

```dockerfile
# 示例思路（锁定 DuckDB v2.0.1）
RUN duckdb -c "INSTALL quack; INSTALL cache_httpfs FROM community; INSTALL duckdb_object_storage FROM community; INSTALL observefs FROM community;"
```

并将扩展目录持久化到镜像内的固定路径（通过 `SET extension_directory = '/opt/duckdb/extensions';` 指定）。

### 7.3 Server Launcher 设计（Rust）

使用 Rust 二进制（`crates/server`）作为进程监督器（Supervisor），通过子进程管道托管预装的 `duckdb` CLI：
- 启动阶段通过 `clap` 解析 CLI 参数（及可选 `--config` 文件）构造并校验 `ServerConfig`，生成初始化 SQL（扩展加载、S3 Secret 配置、`duckdb_objfs_*` 参数、`ATTACH` 与 `CALL quack_serve(...)`），通过 `stdin` 管道发送给 `duckdb` 子进程并保持会话存活。
- 使用 `tokio::signal` 监听 `SIGTERM` / `SIGINT`，收到后通过 `stdin` 管道向 `duckdb` 发送 `CALL quack_stop(...); CHECKPOINT objdb; .exit` 并等待子进程干净退出。
- 可通过独立轻量 HTTP Server（如 `axum`，监听 `9495`）提供 `/healthz` 与 `/metrics` 端点（通过本机 `quack` 查询统计函数），与 `quack` 数据端口（`9494`）解耦。

### 7.4 建议代码仓库结构（Cargo Workspace）

```text
duckdb-objserver/
├── Cargo.toml                 # Cargo Workspace 根配置
├── DESIGN.md                  # 本文档
├── README.md
├── crates/
│   ├── duckdb-cli-wrapper/    # 预装 duckdb v2.0.1 二进制的受管会话封装（参考 duckdb-session-wrapper）
│   ├── server/                # DuckDB Server 二进制（CLI args -> Config、quack_serve、优雅停机、/healthz & /metrics）
│   └── client/                # Rust Client 库 & CLI（quack 连接封装、重试、后续集成 duck_schema）
├── deploy/
│   ├── docker/
│   │   └── Dockerfile         # 多阶段构建 Rust Server + 预装 DuckDB v2.0.1 扩展
│   ├── k8s/
│   │   ├── namespace.yaml
│   │   ├── configmap.yaml
│   │   ├── secret.example.yaml
│   │   ├── deployment.yaml    # replicas: 1, strategy: Recreate
│   │   ├── service.yaml       # ClusterIP
│   │   └── networkpolicy.yaml # 限制仅允许授权 Client Pod 访问 9494
│   └── local/
│       └── docker-compose.yaml # MinIO + duckdb-objserver 本地联调环境
└── tests/                     # Rust 端到端集成测试（并发、持久化、鉴权）
```

---

## 8. 可观测性与运维

### 8.1 内置统计与指标

Server 结合 `duckdb_object_storage` 与 `observefs` 提供全链路存储与文件系统可观测性，可由 Server 包装层定期查询并暴露为 Prometheus 指标（端口 `9495`）或由管理员通过 `quack` 直接查询：

- **SlateDB / Object Storage 层（`duckdb_object_storage`）**：
  - `SELECT * FROM duckdb_objfs_cache_stats();` — 监控三层缓存（`memory_data` / `memory_metadata` / `persistent`）的命中率、Miss 数与驱逐字节。
  - `SELECT * FROM duckdb_objfs_io_stats();` — 监控对象存储各类 I/O 请求数、吞吐与延迟分布。
- **DuckDB Filesystem 层（`observefs`）**：
  - `SELECT observefs_get_profile();` — 查看所有被包装文件系统的 I/O 延迟直方图、分位数（进程级与 Bucket 级）及操作统计。
  - `SELECT * FROM observefs_external_file_cache_access_record();` — 监控 DuckDB External File Cache 的命中、未命中与部分命中情况。
  - `SELECT * FROM observefs_list_registered_filesystems();` / `SELECT observefs_wrap_filesystem('<fs_name>');` — 按需包裹已注册的文件系统以扩展观测范围。
  - `SELECT observefs_clear();` — 重置统计窗口，便于压测或排障时采集增量数据。

### 8.2 典型故障与恢复

| 故障场景 | 表现 | 恢复机制 |
| --- | --- | --- |
| **Server Pod 崩溃 / OOMKill** | Client 收到连接断开错误 | K8s 自动重启 Pod -> 新 Pod 从 S3 Manifest + WAL 恢复已提交数据 -> Client 重连恢复服务。 |
| **配置更新 / 镜像升级** | 出现短暂停服窗口（`Recreate`） | 旧 Pod 优雅 `CHECKPOINT` 并退出 -> 新 Pod 拉起并 Ready -> Client 退避重连。 |
| **对象存储限流 / 短暂抖动** | 写入或冷读延迟升高 | OpenDAL 内置重试；调大 Foyer 内存缓存与本地 `emptyDir` SST Cache 降低 S3 请求频率。 |
| **误操作启动第二个写 Pod** | 旧 Pod 在 Flush/Checkpoint 时报 I/O 错误 | 通过 K8s `Recreate` 策略 + 禁止 HPA 扩缩容规避；告警监控 Pod 副本数 `> 1`。 |

---

## 9. 本地开发与测试计划

1. **本地 Docker Compose 环境**
   - 启动 `MinIO`（自动创建测试 Bucket）+ `duckdb-objserver` 容器。
2. **核心测试用例**
   - **基础 CRUD**：Client 通过 `quack` 执行 `CREATE TABLE / INSERT / SELECT / UPDATE / DELETE`。
   - **持久化与恢复**：写入数据 -> 正常停止并销毁 Server 容器（模拟 `SIGTERM`） -> 重新启动 Server 容器 -> Client 验证数据完整保留；再模拟 `SIGKILL` 强制崩溃，验证 WAL 恢复能力。
   - **多客户端并发**：启动 10+ 并发 Client 同时读写，验证连接隔离、结果正确性及并发冲突处理。
   - **鉴权校验**：错误 Token / 缺失 Token 被拒绝，正确 Token 放行。
   - **K8s 端到端验证**：在 `kind` 或 `minikube` 集群中部署 `deploy/k8s/` + MinIO，验证 `Service` 发现、`Recreate` 升级流程及 Probe 行为。

---

## 10. 实施计划（PR Breakdown）与后续演进

### 10.1 核心实施 PR 拆分

| PR | 主题 | 核心交付物 | 验收标准 |
| --- | --- | --- | --- |
| **PR 1** | **Cargo Workspace & `crates/duckdb-cli-wrapper`** | `Cargo.toml`、`crates/duckdb-cli-wrapper`（`DuckdbSession`、`ExtensionSpec`、`S3SecretConfig`、`ObjectStorageMount`、`QuackServeConfig`、`QuackAttachConfig` 及单测/本地 DuckDB `v2.0.1` 集成测试）。 | `cargo test` 全量通过（含本地 `duckdb_object_storage` 重启持久化、`cache_httpfs` S3 Secret、`observefs` 验证）。 |
| **PR 2** | **Rust Server 启动器（`crates/server`）** | CLI args -> `ServerConfig`（`clap` + `--config` TOML + `--*-file`）、基于 `duckdb-cli-wrapper` 按顺序加载扩展并启动 `quack_serve`、`SIGTERM`/`SIGINT` 优雅停机（`quack_stop` + `CHECKPOINT`）。 | 配置单测通过；本地 `local`/`memory` backend 启动 Server，通过 `quack` 完成建表/写入/查询，重启后数据完整。 |
| **PR 3** | **Rust Client 封装（`crates/client`）与多客户端并发/鉴权测试** | CLI args -> `ClientConfig`、基于 `duckdb-cli-wrapper` 封装 `quack` 连接（默认 `DISABLE_SSL true`、指数退避重连、非交互/交互模式）及 `tests/`（鉴权、10+ 并发读写、持久化重启测试）。 | `cargo test` 全量通过。 |
| **PR 4** | **Docker 镜像（DuckDB v2.0.1 扩展预装）与本地 MinIO 联调** | `deploy/docker/Dockerfile`（安装 DuckDB `v2.0.1` 并预装扩展至固定目录）、`deploy/local/docker-compose.yaml`（MinIO + Server）、S3 后端集成测试（含 `SIGKILL` 崩溃 WAL 恢复验证）。 | `docker compose up` 后跑通全部集成测试，容器重启与强杀不丢数据。 |
| **PR 5** | **Kubernetes 部署清单与集群内端到端验证** | `deploy/k8s/`（`configmap.yaml`、`secret.example.yaml`、`deployment.yaml` [`replicas: 1`, `strategy: Recreate`]、`service.yaml` [`ClusterIP`]）及多 Client Pod 集群内冒烟脚本。 | 在 `kind`/`minikube` + MinIO 环境部署后，多 Client Pod 通过 `ClusterIP` 并发读写成功，`kubectl rollout restart` 无 SlateDB Fencing 报错。 |
| **PR 6** | **可观测性与生产加固** | Server 管理端口 `9495`（`/healthz` HTTP Probe + `/metrics` Prometheus 采集 `duckdb_objfs_cache_stats()`、`duckdb_objfs_io_stats()`、`observefs_get_profile()`、`observefs_external_file_cache_access_record()`）、后台定时 `CHECKPOINT`、`deploy/k8s/networkpolicy.yaml`。 | 压测后 `/metrics` 指标准确更新，`SIGTERM` 时 `/healthz` 立即返回 503 并等待刷盘退出。 |

### 10.2 Follow-up Items

- **Follow-up PR 7：Schema Management（Client 侧集成 `duck_schema`）**
  - 在 `crates/client` 侧引入 `duck_schema` 社区扩展（支持 DuckDB `v2.0.1`），实现按表维度的版本化 Schema 演进：
    - 支持 `duck_schema_evolve` / `duck_schema_evolve_file`（前向迁移）、`duck_schema_rollback`（原子回滚 N 个版本）、`duck_schema_version`（版本查询）及 `_duck_schema.table_versions` 元数据审计。
    - 重点验证 `duck_schema` 在 Client 侧通过 `quack` 操作远端 `objdb` 时的执行路径（特别是本地 `.sql` 迁移文件读取与远端事务原子性、多 Client 并发触发迁移时的幂等与锁控制）。
  - 在 `crates/client` CLI 中暴露 `migrate evolve / rollback / status` 子命令。
- **后续读扩展（按需）**：利用 `duckdb_object_storage` 支持**多只读实例与单写实例共存**的特性，增加独立的只读 `Deployment`（`ATTACH ... (READ_ONLY)`）+ 只读 `ClusterIP` Service，实现读写分离（只读副本有约 ~10s 的 Manifest 刷新延迟）。

### 10.3 待确认事项
- **目标对象存储与凭证方式**：生产环境是 AWS S3、GCS（S3 兼容模式）还是自建 MinIO？凭证偏好 Static Key 还是 IRSA / Workload Identity？
