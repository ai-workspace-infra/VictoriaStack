# Victoria 遥测归档网关

远端归档节点只接收遥测并上传对象，不运行 Victoria 查询引擎。计算节点上的 VictoriaMetrics、VictoriaLogs 和 VictoriaTraces 继续提供在线查询。恢复时，从 S3 下载对象，在隔离的查询/恢复节点上校验并回放。归档对象采用原始上报格式，不能替代 Victoria 的在线数据库目录或原生备份格式。

```text
SIT 采集端
  ├─ 归档 → https://victoria-archive-hk.svc.plus → Fluxgate → vmauth → 归档服务 → S3FS → S3
  └─ 实时 → 查询节点的 VictoriaMetrics / VictoriaLogs / VictoriaTraces ← Grafana

历史回放 → 查询节点直接从 S3 下载 → 校验并导入对应 Victoria 引擎
```

| 信号 | 接收路径 | 格式 |
| --- | --- | --- |
| 指标 | `/api/v1/write` | Prometheus Remote Write v1 |
| 日志 | `/insert/jsonline` | JSON Lines，支持 gzip |
| 日志 | `/v1/logs`、`/insert/opentelemetry/v1/logs` | OTLP/HTTP |
| 链路 | `/v1/traces`、`/insert/opentelemetry/v1/traces` | OTLP/HTTP |

需要实时查询时，从采集端双投，在线写入和归档写入各自使用独立的队列。查询节点为在线保留窗口提供块盘和索引。回放到独立恢复实例可避免把同一批历史数据重复导入在线实例。

vmagent 用 `-remoteWrite.forcePromProto` 发送 Prometheus 协议。Vector 用 `application/x-ndjson` 发送 JSON Lines。需要日志流字段、时间字段或租户时，用协议支持的请求头，归档端拒绝查询参数。OTLP 可用 gzip。向 SIT 当前的 VictoriaTraces v0.1.0 回放时，采集端使用 OTLP/HTTP protobuf。单批请求最大 4 MiB，最多同时处理 4 批。采集端保留有上限的持久队列，并在收到 503 时重试。

## 香港部署

1. 用管理 SSH 连接 `hk-xconnect-01.svc.plus`，按固定提交运行 `ansible-pull`，使用发布包的 SHA-256。Playbooks 负责非登录服务账号、S3FS、160 MiB `tmpfs`、挂载保护、vmauth 和独立 Fluxgate 站点。先运行 `--check` 验证主机输入，再执行部署。 [Playbooks 部署入口](https://github.com/ai-workspace-infra/playbooks/blob/76a1a023046b58c0eb400439875453a78d2174ff/roles/vhosts/victoria_archive/README.md)
2. 分别交付 HK 的 S3FS 引导凭据、归档 HTTP 鉴权配置、SIT 的 S3 只读凭据。S3FS 身份在专用桶内使用 `GetBucketLocation`、`ListBucket`、`GetObject` 和 `PutObject`；SIT 身份只需列举和读取。桶的保留和清理由存储侧管理。核对 HK 上实际安装的 S3FS 版本、挂载类型和可用内存。
3. Fluxgate 复用当前 443 listener，证书覆盖 `victoria-archive-hk.svc.plus`。vmauth 和归档进程各自监听回环地址。DNS 由入口管理流程指向采集端实际可达的 HK 地址。发布 DNS 前，可在实际采集端用 `curl --resolve "victoria-archive-hk.svc.plus:443:$HK_IP" -X POST https://victoria-archive-hk.svc.plus/api/v1/write` 验证 TLS、Host/SNI 和匿名写入返回 `401`。若选用 One 私网，以采集端到 One 地址的路径为准。

## 首条指标验收

在 SIT 用独立的 vmagent 采集一条带唯一 `proof` 标签的指标。为该实例配置固定的归档 URL、独立持久卷和归档鉴权文件。归档版 Prometheus Remote Write 使用 `-remoteWrite.forcePromProto=true`。测试实例可用 `-remoteWrite.maxBlockSize=1MiB` 和 `-remoteWrite.maxDiskUsagePerURL=512MiB`，其中队列路径通过 `-remoteWrite.tmpDataPath` 指定。生产队列按峰值流量和可承受中断时长测量后设定，并监控待发送字节和丢弃计数。 [vmagent 磁盘队列说明](https://docs.victoriametrics.com/victoriametrics/vmagent/#calculating-disk-space-for-persistence-queue)

1. 记录采样时间、`proof` 标签、归档端应答和 S3 对象键。按接收时间的 UTC 小时定位 `metrics/` 下的对象。
2. 在 SIT 用独立只读身份直接下载并校验该对象。成功导入隔离 VictoriaMetrics 后，用样本原始时间窗口和 `proof` 标签查询，核对时间戳及值。记录桶、对象键、负载 SHA-256 和查询结果。
3. 在隔离采集实例上验证网络或归档端返回 `503` 时队列保留数据，恢复后查到故障期间原始时间戳的样本。日志和链路依次重复真实 S3 回读检查，分别用唯一日志标记及 Trace ID 查询。

## OTLP 日志与链路归档

`otelcol-archive.example.yaml` 用于独立的 OTel Collector Contrib 验收实例。日志和链路各有一个导出器、一份持久队列和独立的重试。部署时为两个目录分别挂载有容量约束的持久卷，由 Vault 交付归档用户名和密码。每个队列的 `queue_size` 限制待发送请求数，持久卷限制实际磁盘用量。保留已有实时流水线，按实际采集端测得的流量调整归档队列。 [OTel Collector v0.114.0 队列配置](https://github.com/open-telemetry/opentelemetry-collector/blob/v0.114.0/exporter/exporterhelper/README.md#persistent-queue)

对 SIT 的 VictoriaLogs，使用 `/select/logsql/query` 按唯一日志标记查询。对 VictoriaTraces，使用 `/select/jaeger/api/traces/<trace_id>` 核对 Span。先用隔离对象验证回放，再接入持续投递。 [VictoriaLogs 查询](https://docs.victoriametrics.com/victorialogs/querying/) · [VictoriaTraces 查询](https://docs.victoriametrics.com/victoriatraces/querying/)

## 对象格式

键名为 `<signal>/YYYY/MM/DD/HH/<接收时间>-<随机ID>.batch`，时间统一 UTC。第一行是 UTF-8 JSON 元数据，换行后的全部字节是原始请求体。元数据记录协议路径、允许回放的请求头、请求体长度和 SHA-256，不保存入口鉴权信息。

写入遵循 S3FS 的 `fsync` 和关闭语义，两者成功后才应答。写入失败可能留下残缺对象。回放前同时校验长度和 SHA-256，跳过校验失败的对象。原始请求体可能含敏感字段，由采集端在发送前脱敏。

为每个隔离回放目标记录已成功导入的桶和对象键。网络超时后的重试可能生成另一对象键。仅在确认属于同一次投递重试时，将路径、租户路由头及负载 SHA-256 相同的批次合并回放。缺失事件时间的相同日志可能是独立事件，保留其批次。若回放应答丢失，先按标记、样本时间或 Trace ID 查询目标，再决定是否重新导入该批次。

回放时将 `/v1/traces` 和 `/v1/logs` 映射到对应 Victoria 引擎的 `/insert/opentelemetry/...` 路径。使用经授权的独立写凭据，并保留记录的压缩方式和协议头。

在查询节点运行下列命令。用只读 S3 身份下载选定范围，在需要回放的 Victoria 实例中配置覆盖该时间范围的保留期。

```sh
aws s3 cp 's3://ARCHIVE_BUCKET/metrics/YYYY/MM/DD/HH/OBJECT.batch' ./object.batch
python3 replay.py ./object.batch
python3 replay.py ./object.batch --target http://127.0.0.1:8428
```

按信号选择对应 Victoria 实例的地址。远端回放入口使用 HTTPS，可用权限为 0600 的 `--netrc` 文件传入写身份。Grafana 使用查询节点的数据源。S3 对象要先经过上述回放才能通过 Victoria 查询。

## AWS STS 续期

归档节点使用 `systemd/srv-victoria_archive.sts.mount.example`。由主机交付流程填入已有服务 UID/GID，再安装为 `srv-victoria_archive.mount`。保留 `run-victoria_archive_cache.mount`。

- 在与归档节点同架构的 Linux 构建环境运行 `cc -O2 -Wall -Wextra -Werror -shared -fPIC credentials/s3fs-sts.c -o victoria-archive-cred.so`。安装到 `/usr/local/lib/victoria-archive-cred.so`，安装辅助程序到 `/usr/local/libexec/victoria-archive-sts`。二者由 root 管理。
- IAM 引导身份仅可签发名为 `sit-victoria-archive` 的联邦会话，并对专用桶执行 `GetBucketLocation`、`ListBucket`、`GetObject` 和 `PutObject`。辅助程序为每个会话显式附加同范围策略，不授予删除权限。
- 通过主机专用的安全交付渠道，将引导 Access Key ID 和 Secret Access Key 分两行送入 `systemd-creds encrypt --with-key=host --name=archive-bootstrap - /etc/credstore.encrypted/victoria-archive-bootstrap`。加密输出仅 root 可访问。换机时在新主机重新加密。
- 确认网关无活动写入后切换挂载单元。验证 systemd 配置、S3FS 挂载和服务账号读写，随后启用开机挂载。检查 `journalctl -t victoria-archive-sts` 中的签发时间。S3FS 在请求时刷新临近到期的会话；续期验收需证明挂载 ID 保持不变，刷新后对象可读写。

Fluxgate uses a Caddyfile-compatible DSL. The deployed edge service is Pingora-based Fluxgate, not the Caddy server; validate and reload it with its own CLI.
