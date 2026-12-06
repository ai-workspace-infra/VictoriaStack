# Victoria 遥测归档网关

远端归档节点只接收遥测并上传对象，不运行 Victoria 查询引擎。计算节点上的 VictoriaMetrics、VictoriaLogs 和 VictoriaTraces 继续提供在线查询。恢复时，从 S3 下载对象，在隔离的查询/恢复节点上校验并回放。归档对象采用原始上报格式，不能替代 Victoria 的在线数据库目录或原生备份格式。

```text
10.67.0.5 采集端
  ├─ 归档 → https://victoria-archive.svc.plus:443 → Fluxgate → vmauth → 归档服务 → S3FS → S3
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

## 安装

1. 在构建机使用 Go 1.25 或更新版本，从本目录以 `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o victoria-archive .` 构建。按归档节点架构选用二进制。
2. 在目标安装发行版提供的 `s3fs` 软件包，建立无登录权限的 `victoria-archive` 系统用户和同名组。安装二进制到 `/usr/local/bin/victoria-archive`，复制 `systemd/` 中的服务和缓存挂载单元到 `/etc/systemd/system/`。
3. 将 `srv-victoria_archive.mount.example` 渲染为 `srv-victoria_archive.mount`。填写归档专用桶、服务 UID 和 GID。S3 兼容端点可追加 `url=https://...`、`endpoint=...` 和按提供商要求配置 `use_path_request_style`。生产凭据由系统管理流程以 root 所有、0600 权限放入模板指定的运行时文件，重启时需先重新注入。S3FS 凭据按专用桶授权 `GetBucketLocation`、`ListBucket`、`GetObject` 和 `PutObject`，不授予 `DeleteObject`；归档 HTTP 服务只实现接收/写入接口，不提供对象查询或删除 API。严格 write-only 身份若为硬性要求，应改用经验证的直接 PutObject 上传实现，而不是假设 S3FS 可以无读取/列举权限运行。桶的保留和清理由存储侧管理。S3FS 临时挂载按需使用内存，容量上限为 160 MiB。S3FS 1.97 在当前参数下要求至少 110 MB 可用空间。160 MiB 已通过隔离的 S3FS 1.97 写入及拒绝写入测试，目标主机仍需核对实际版本和可用内存。
4. 执行 `systemctl daemon-reload` 和 `systemctl start victoria-archive.service`。安装固定版本的 `vmauth-prod` 到 `/usr/local/bin/`，并加载 `victoria-archive-vmauth.service`。用独立写身份渲染 `vmauth.yaml.example`，由系统管理流程将配置注入 `/run/victoria_archive_vmauth.yaml`，权限为 root:root 0600。vmauth 仅监听本机 18427 端口。将 `fluxgate-site.conf.example` 安装为 `/etc/fluxgate/conf.d/victoria-archive.svc.plus.conf`。目标节点现有 Fluxgate 以 `/etc/fluxgate/Fluxgatefile` 启动并导入 `conf.d/*.conf`；新站点复用当前 443 listener，不新建端口或覆盖旧路由。TLS owner 需把证书和私钥分别交付到 `/etc/fluxgate/tls/victoria-archive.svc.plus.fullchain.pem` 与 `/etc/fluxgate/tls/victoria-archive.svc.plus.key`，证书 SAN 必须包含该 hostname；不复用现有其他站点证书。用目标主机正在运行的 Fluxgate 版本执行 `fluxgate validate --strict-gitops --offline --config /etc/fluxgate/Fluxgatefile`，然后通过 `fluxgate reload` 热加载。One 私网 DNS 由 IaC/DNS owner 将该独立域名指向归档节点 One IP。客户端直接向 `/api/v1/write`、`/insert/jsonline`、`/v1/logs` 或 `/v1/traces` 发送，不增加路径前缀。
5. 使用 `curl --resolve victoria-archive.svc.plus:443:<归档节点One IP>` 分别验证 TLS SAN/证书链、Host/SNI 路由和归档 Basic Auth，不修改公网 DNS。随后从采集端发送带独立标记的指标、日志和链路各一批。用独立只读 S3 身份下载三个对象并校验负载。确认未授权请求被拒。用测试桶验证存储中断时返回 503、恢复后能重试，重启后也能从 S3 读取对象。验收后启用服务随系统启动。

## 对象格式

键名为 `<signal>/YYYY/MM/DD/HH/<接收时间>-<随机ID>.batch`，时间统一 UTC。第一行是 UTF-8 JSON 元数据，换行后的全部字节是原始请求体。元数据记录协议路径、允许回放的请求头、请求体长度和 SHA-256，不保存入口鉴权信息。

写入遵循 S3FS 的 `fsync` 和关闭语义，两者成功后才应答。写入失败可能留下残缺对象。回放前同时校验长度和 SHA-256，跳过校验失败的对象。网络超时后发送端重试可能形成重复归档，回放侧按需要消重。原始请求体可能含敏感字段，由采集端在发送前脱敏。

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
