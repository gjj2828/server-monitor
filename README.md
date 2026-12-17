# ServerMonitor

Linux 服务器的 CPU、带宽与每日流量监控。每台服务器运行同一个静态程序，选一台兼任汇总机。汇总机通过飞书自建应用给指定用户发告警，并在**北京时间 06:00** 发送上一自然日的统一日报。普通节点只需出站连接，无需飞书凭据。

适用于 Linux amd64 与 arm64。运行环境需要可读的 /proc、可写数据目录、正确的系统时间，以及汇总机访问飞书 HTTPS API 所需的系统根证书。程序内置时区数据。

[设计与边界](docs/design.md) · [完整配置](deploy/config.full.toml) · [普通节点](deploy/agent.toml) · [汇总机](deploy/collector.toml) · [systemd](deploy/server-monitor.service)

## 部署

### 1. 准备二进制和 DNS

从 GitHub Actions 的 Linux 构建产物下载压缩包，解压后进入 dist。带 v 前缀的版本标签还会生成 Release。只下载单个架构时，使用 checksums.txt 中对应的一行校验。

```sh
sha256sum -c checksums.txt
# x86_64 使用 amd64，aarch64 使用 arm64
install -m 0755 server-monitor-linux-amd64 ./server-monitor
./server-monitor version
```

将 monitor.example.com 的 A 或 AAAA 记录指向汇总机，使用纯 DNS 解析。仅汇总机开放入站 TCP 29443，确保各节点能访问它。可以按来源 IP 限制防火墙。普通 HTTP 反向代理无法直接转发此协议。

### 2. 离线签发证书

在可信 Linux 机器上的空目录执行一次。替换为你的真实汇总域名，使用同一个域名配置客户端。证书命令不会覆盖已有文件。

```sh
umask 077
./server-monitor cert init --domain monitor.example.com
./server-monitor cert info
```

| 文件 | 放在哪里 |
|---|---|
| ca.key 和 ca.crt | 一起离线备份。绝不将 CA 私钥分发到任何运行节点 |
| server.pem | 仅汇总机。包含 ServerAuth 证书、私钥和 CA 公共证书 |
| agent.pem | 同组普通节点共享。包含 ClientAuth 证书、私钥和 CA 公共证书 |

通过安全渠道分发 PEM。配置和 PEM 均设为 0600，仅允许运行账号读取。不要把实际配置、身份文件或数据目录提交到 Git。客户端验证域名和证书链，双方均验证证书用途。

### 3. 汇总机

在程序工作目录放置 server.pem 和以下 config.toml。使用飞书自建应用，开启机器人能力，申请以应用身份发消息的权限并发布版本。确认接收人位于可用范围，open_id 属于该应用。

```toml
node_id = "香港-01"
is_collector = true

[feishu]
app_id = "cli_REPLACE_ME"
app_secret = "REPLACE_ME"
open_id = "ou_REPLACE_ME"
```

```sh
./server-monitor check
# 可选，以下命令会向配置的接收人实际发送一条消息
./server-monitor test-notify
./server-monitor run
```

### 4. 普通节点

在每台机器上放置对应的二进制、agent.pem 和 config.toml。每台使用不同的名称，省略 node_id 则使用 hostname。collector 填域名，不带协议和端口。

```toml
node_id = "东京-01"
collector = "monitor.example.com"
```

执行 `./server-monitor check` 验证本机配置、证书和采样网卡，再执行 `./server-monitor run`。看到 registered with 表示已完成双向握手和注册。节点首次运行会在本地数据库生成独立 ID，切勿复制其他节点的数据目录。共享客户端证书只证明组成员资格，不能阻止持有者伪造其他节点的身份。

### 5. 作为 systemd 服务启动

以下示例假设已将当前机器需要的三个文件放在当前目录，并将仓库 deploy 目录放在旁边。使用专用账号，首次安装时创建一次。

```sh
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin server-monitor
sudo install -m 0755 server-monitor /usr/local/bin/server-monitor
sudo install -d -m 0750 -g server-monitor /etc/server-monitor
# 汇总机将下一行的 agent.pem 改为 server.pem
sudo install -m 0600 -o server-monitor -g server-monitor config.toml agent.pem /etc/server-monitor/
sudo install -m 0644 deploy/server-monitor.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now server-monitor
sudo journalctl -u server-monitor -f
```

服务从 /etc/server-monitor 读取配置和证书。systemd 自动设置 STATE_DIRECTORY 为 /var/lib/server-monitor 并管理权限。直接运行时默认使用 ./data。完整配置示例中的 storage.dir 是显式覆盖项，使用服务时请删去该行或使用 /var/lib/server-monitor。切换运行方式前保留原数据目录，防止生成新身份。

## 统计与告警

| 项目 | 默认行为 |
|---|---|
| CPU | 每 10 秒计算全核忙碌率，idle 和 iowait 计为空闲，90% 触发 |
| 网络 | 默认路由网卡，收发合计 20 Mbps 触发。峰值为同一窗口收发之和的最大值 |
| 分方向速率、每日入站、出站和总量 | 分别配置，默认只统计。设阈值 0 关闭对应告警 |
| 持续异常 | 每 30 分钟提醒，连续 60 秒低于阈值的 90% 后恢复。重复提醒不增加告警次数 |
| 每日流量 | 1 GB 为十亿字节。每个累计量阈值每日只提醒一次，零点重置 |
| 节点状态 | 默认每 60 秒心跳，5 分钟失联。首次加入、失联、恢复通知默认关闭 |
| 飞书 | 默认合并 5 秒内的通知，每秒最多 1 条，每分钟最多 20 条。日报默认卡片，可改 text |
| 数据保存 | 本地 bbolt 保存聚合值，默认保留 60 天，启动及每 24 小时清理。在启动时检查大文件是否需要压缩 |

只写需要覆盖的字段。例如把以下内容追加到普通节点配置，选择两张互不重叠的网卡，设置单向和累计告警。

```toml
[monitor]
interfaces = ["eth0", "eth1"]

[alert]
total_mbps = 500
outbound_mbps = 300
daily_total_gb = 100
```

多张指定网卡合计统计。任一网卡缺失、切换、计数回退或采样中断时会留下缺口。跨零点的正常窗口按时长比例分摊。节点清单由成功注册记录建立，从未注册的服务器无法检测。

### 日报示例

```text
监控日报 2026-07-10

香港-01 · 覆盖 100%
CPU 告警 2 次 · 网络告警 1 次
峰值 CPU 96.8% · 峰值网络 51.07 Mbps

东京-01 · 覆盖 100%
峰值 CPU 32.1% · 峰值网络 8.20 Mbps
```

有采样时，日报省略次数为 0 的告警。两项均为 0 时只显示节点名、覆盖率和峰值。

覆盖率为有效采样时长占全天的比例。CPU 和网络覆盖率相同时只显示一次，不同时分别显示。缺少采样的指标用「—」标记。单机峰值网络取同一采样窗口内入站与出站速率之和的最高值。每日累计流量仍用于阈值判断。

## 断线、维护与迁移

- 节点每 5 分钟发送累计快照，零点交付终稿。汇总机落盘后返回 ACK。断开时自动重连，普通节点继续统计，但汇总机故障期间不能实时发飞书。
- 过期告警保留最多 24 小时，未交付统计和日报默认保留 7 天。每个队列默认最多一万条，超限丢弃最旧项并记录日志。失败退避重试，极端超时可能重复送达。
- 启动时给节点 5 分钟补传，检查最近一期已到期的日报。迟到数据更新存档，不自动再发一份。
- 数据库为单进程独占。以下维护命令需要先停止服务，在正确的工作目录以原服务用户执行。systemd 部署请同时设置 `STATE_DIRECTORY=/var/lib/server-monitor`。status 显示本地统计和节点，report 默认只预览，加 --queue 会在恢复服务后补发。

```sh
./server-monitor status
./server-monitor report 2026-07-10
./server-monitor report 2026-07-10 --queue
./server-monitor cleanup
```

### 更换汇总机

1. 停止新旧两台的服务，分别备份各自 monitor.db。保留新机器原有的配置名和数据目录。
2. 将旧汇总机数据库的副本安全传到新机，命名为 old-collector.db。迁移 server.pem 和飞书配置，改为 is_collector = true 并删除 collector 设置。
3. 在新机执行 `./server-monitor import-collector old-collector.db --replace-collector-data`。该操作会替换汇总名册、收件记录和发信队列，保留新机本地采样、待上报记录和节点 ID。
4. 启动新汇总机，更新 DNS。普通节点每 60 秒复查地址。原汇总机如需继续监控，改用普通节点配置和 agent.pem，移除服务端私钥和飞书凭据，保留本机数据。只运行一台汇总机。

### 告警补传和异常消息

- 同一节点、指标和异常开始时间构成一次事件。如果恢复时旧告警仍在排队，汇总端会用包含开始时间的恢复摘要替换旧告警。已经发到飞书的消息无法撤回。其他节点或指标照常重试。
- 每条告警在首次入队时生成独立随机 ID，消息重传沿用原 ID。汇总端在告警的 24 小时有效期内去重。恢复旧备份可能令传输序号变小，汇总机会记录日志并逐条核对。备份缺失期间的数据无法凭空恢复。
- 断网或写入失败时保留原消息重试。汇总端明确拒绝的无效事件或快照（如时间超前超过 5 分钟）在发送端单独保存，不会阻塞后续上报。可以通过 status 查看隔离记录。默认保留 7 天，受 pending_retention_days 控制，最多 100 条且不超过 max_pending_messages，不自动重发。
- 飞书待发消息按下次可发送时间建立索引，重启和导入时自动重建。迁移前备份数据库，先升级汇总端再升级普通节点。旧版节点尚不支持单条拒绝响应，应尽快一起升级。

### 退役或重装节点

如果只是重启或迁移同一节点，请保留它自己的数据库。只有确定旧节点不再使用时，才在汇总机上执行退役。停止旧节点和汇总服务，备份数据库，按上文维护说明使用正确的数据目录。

```sh
./server-monitor status
# 将 OLD_UUID 换成旧节点的 32 位十六进制 ID
./server-monitor node retire OLD_UUID
```

重新启动汇总服务后，新节点可以使用原名称和全新数据库接入。退役会清除该节点未发送的独立告警、上下线通知并停止缺报提醒。已采集的日报按原保留期保存，不与新机器合并。旧 ID 的禁用记录长期保留，不能用该 ID 再次注册。此操作不吊销共享证书，私钥泄露时仍需换发证书。

### 续期及泄露处理

根证书有效期 20 年，叶证书最多 5 年。使用 `cert info` 检查到期时间。在保存 ca.key 和 ca.crt 的离线目录执行 `./server-monitor cert renew --domain monitor.example.com`，新 PEM 写入 renewed 子目录。验证后分发给对应角色并重启。**同一 CA 续签不会撤销旧证书。** 如果共享私钥泄露，应在新空目录重新初始化 CA，替换全部角色的 PEM，彻底移除旧信任链。

## 开发验证

使用 Go 1.26 或更新版本。运行 `go vet ./...`、`go test -race ./...` 和 `./build.sh`。测试使用临时 CA、回环 TCP 和模拟飞书 HTTP 服务。静态二进制及 checksums.txt 位于 dist。
