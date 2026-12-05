# Parallel · 单端口多节点并行代理网关（Go + mihomo）

面向 **日常上网 + 高清流媒体** 的轻量级自托管并行代理网关。通过 Go 控制面托管官方 `mihomo` 内核，局域网设备只需填写一个代理地址和端口（`:7890`，同时支持 HTTP 与 SOCKS5），即可按流量场景自动分发到多个节点并行加速。

---

## 核心架构

- **控制面与数据面分离**：
  - Go 主程序（`cmd/parallel`）负责订阅解析清洗、Web 管理面板（`:9090`）、节点健康/速度/解锁探测、以及场景化代理池调度。
  - 数据面完全交由内置 `mihomo` 子进程处理，对外暴露唯一业务代理端口 `:7890`，本地控制 API 绑定在 `127.0.0.1:9091`。
  - 测速与流媒体解锁探测走独立的本地 `probe-in` listener（`127.0.0.1:17891` → `__PROBE__` select 组），与业务代理流量隔离。
- **场景化并行分流规则**：
  - **国内直连**：`GEOIP,LAN`、`GEOSITE,private`、`GEOSITE,cn`、`GEOIP,CN` 全部 `DIRECT`。
  - **⚡ 视频高速并行池**（YouTube / `googlevideo.com` / Twitch / Bahamut / Emby）：`load-balance (round-robin)` 连接级轮询，分片并发跑满多节点带宽。
  - **🎬 流媒体解锁池**（Netflix / Disney+ / HBO / Prime Video / OpenAI / Claude）：仅从已验证解锁节点中筛选，采用 `url-test` 保持出口 IP 稳定，避免风控与掉登录。
  - **🌐 日常粘性并行池**（其余境外流量 `MATCH`）：`load-balance (consistent-hashing)` 按目标域名一致性哈希，同一站点固定节点、不同站点并发分散到多个健康节点。

---

## 核心调度算法与稳定性设计

节点评估与分池由 `internal/probe` 与 `internal/mihomo/configgen.go` 协同完成：

1. **EWMA 平滑与延迟抖动估计**
   - 延迟探测采用指数加权移动平均（$\alpha = 0.3$）：`LatencyEWMA = 0.3 * delay + 0.7 * LatencyEWMA`，同时统计平均偏差抖动 `LatencyJitterMs`。
   - 吞吐测速同样采用 EWMA（12 小时内复测 $\alpha = 0.5$，超时则替换），避免单次网络毛刺导致剧烈重排。

2. **连续失败熔断与滑动窗口可靠性**
   - 维护每节点的 `SuccessCount`、`FailureCount` 与 `ConsecutiveFails`（总样本超 40 次自动折半滑动衰减）。
   - 单次延迟探测超时仅计入失败并按 $0.75^{\text{ConsecutiveFails}}$ 降权，**连续失败 3 次（`ConsecutiveFails >= 3`）才触发熔断标红（`LatencyMs = -1`）**，防止偶发抖动误踢节点。

3. **测速时间衰减（12 小时半衰期）**
   - 对记录了 `SpeedTestedAt` 的测速结果按 $2^{-\Delta t / 12\text{h}}$ 进行时间衰减，防止陈旧测速结果长期压制新探测到的低延迟健康节点。

4. **三场景多目标归一化评分**
   - 将延迟（`1 / (1 + lat/150)`）、抖动（`1 / (1 + jitter/50)`）、衰减后吞吐（`speed / (speed + 50)`）与平滑成功率归一化到 $[0, 1]$ 后，按池分别加权：
     - **视频池**：`0.50*speed + 0.20*latency + 0.20*reliability + 0.10*jitter`
     - **日常池**：`0.45*latency + 0.25*reliability + 0.20*speed + 0.10*jitter`
     - **流媒体池**：`0.35*reliability + 0.30*latency + 0.20*jitter + 0.15*speed`

5. **视频池相对速度门槛（消除木桶效应）**
   - 在候选集中当最高有效速度 $\ge 10\text{ Mbps}$ 时，过滤掉有效速度低于最高速度 **50%** 的慢节点（至少保留 1 个节点），避免慢节点在 `round-robin` 下拖慢视频分片缓冲。

6. **迟滞粘性（Hysteresis）与 Diff-before-Reload**
   - 上一轮已在对应池中的节点在排序时获得 **1.15x（+15%）迟滞保留偏置**，新节点必须显著更优才发生替换。
   - 定时探测（60 秒延迟探测 / 手动测速）通过 `ApplyConfigIfChanged` 对比新旧三池成员集合；**池成员无实质变化时跳过 `PUT /configs?force=true` 重载**，避免每分钟重建哈希环造成业务连接闪断。

---

## PVE 512MB 最小 Alpine LXC 部署与运维

生产环境推荐以独立超轻量 Alpine LXC 运行纯二进制（容器内无源码与 Go/Docker 构建工具，实测内存占用约 **72 MiB**、磁盘占用 **55.5 MiB**）：

- **LXC 规格（`VMID 108`）**：
  - 模板：`alpine-3.24-default_20260714_amd64.tar.xz`（非特权容器，`onboot: 1`）
  - 配额：`1` vCPU、`512 MiB` RAM、`128 MiB` Swap、`1 GiB` rootfs（`ssddata`）
  - 网络：`10.10.10.108/24`，Gateway 与 DNS 均为 `10.10.10.1`（直出主路由，绕过旁路由 OpenClash `10.10.10.2`）
- **容器内布局**：
  - 二进制：`/usr/local/bin/parallel`、`/usr/local/bin/mihomo`
  - Geo 数据：`/usr/share/mihomo/{geoip.metadb,geosite.dat,geoip.dat}`
  - 运行用户与数据：`/data`（属主 `parallel:parallel`）
  - 服务配置：`/etc/conf.d/parallel`（`0600`）、`/etc/init.d/parallel`（OpenRC `supervise-daemon` 托管，`stop_post` 确保清理子进程 `mihomo`）

### 常用运维命令（在 PVE 宿主机执行）

```bash
# 查看服务状态 / 重启
pct exec 108 -- rc-service parallel status
pct exec 108 -- rc-service parallel restart

# 查看实时服务日志（默认仅记录启动、重载与告警）
pct exec 108 -- tail -f /var/log/parallel.log

# 查看当前活跃代理连接与累计流量（不修改日志级别）
pct exec 108 -- sh -c 'S=$(sed -n "s/^secret: //p" /data/mihomo/config.yaml); printf "GET /connections HTTP/1.1\r\nHost: 127.0.0.1:9091\r\nAuthorization: Bearer %s\r\nConnection: close\r\n\r\n" "$S" | nc 127.0.0.1 9091'

# 临时开启逐条连接日志（info 级别；配置重载或重启后会恢复 warning）
pct exec 108 -- sh -c 'S=$(sed -n "s/^secret: //p" /data/mihomo/config.yaml); printf "PATCH /configs HTTP/1.1\r\nHost: 127.0.0.1:9091\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: 20\r\nConnection: close\r\n\r\n{\"log-level\":\"info\"}" "$S" | nc 127.0.0.1 9091'
pct exec 108 -- tail -f /var/log/parallel.log
```

---

## Docker 快速部署（可选）

如果部署在 Docker 宿主机上：

```bash
export ADMIN_TOKEN="请替换为你的强随机管理令牌"
# 容器内以 UID 100 运行，需确保数据目录可写
sudo mkdir -p data && sudo chown -R 100:101 data
docker compose up -d --build
```

> 若未设置 `ADMIN_TOKEN`，首次启动会在 `./data/admin_token` 自动生成 32 字节随机令牌。

### 局域网设备接入

所有设备只需配置同一个混合代理端口（同时支持 HTTP / HTTPS / SOCKS5）：
- **Web 管理面板**：`http://10.10.10.108:9090`（或 `http://<宿主机-IP>:9090`）
- **代理地址**：`10.10.10.108:7890`（或 `<宿主机-IP>:7890`）

---

## 开发指南

### 目录结构

```text
parallel/
├── cmd/parallel/
│   └── main.go                  # 进程入口：加载配置、启动 mihomo/探测循环与 HTTP 服务
├── internal/
│   ├── config/
│   │   └── config.go            # EnvConfig、Settings、NodeMetric（含 EWMA/熔断字段）及 state.json 原子持久化
│   ├── mihomo/
│   │   ├── configgen.go         # 场景化评分、迟滞粘性、50% 速度门槛与 mihomo YAML 渲染
│   │   ├── configgen_test.go    # 分池、迟滞、速度门槛与场景区分单元测试
│   │   └── manager.go           # mihomo 子进程守护、热重载与 /proxies、/connections API 客户端
│   ├── probe/
│   │   └── probe.go             # 并发延迟探测、吞吐/解锁测速、EWMA 更新与 Diff-before-Reload 调度
│   ├── sub/
│   │   ├── parser.go            # Clash YAML / Base64 订阅拉取（含 SSRF 校验）、去重与地区识别
│   │   └── parser_test.go       # 订阅解析与 SSRF 校验测试
│   └── web/
│       ├── server.go            # Web 面板 API、令牌认证、CSRF 防护与状态/节点接口
│       ├── server_test.go       # Web 鉴权、安全响应头与 CSRF 测试
│       └── static/              # 内嵌前端静态资源（index.html / app.js / style.css）
├── Dockerfile                   # 多阶段构建（Go 1.24 静态编译 + Alpine 3.21 + mihomo + geodata）
├── docker-compose.yml
├── go.mod
└── go.sum
```

### 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `DATA_DIR` | `/data` | `state.json` 与 `mihomo/` 工作目录 |
| `PROXY_PORT` | `7890` | 对外混合代理端口（HTTP + SOCKS5） |
| `WEB_PORT` | `9090` | Web 管理面板端口 |
| `BIND_ADDR` | `0.0.0.0` | Web 面板监听地址 |
| `MIHOMO_BIN` | `/usr/local/bin/mihomo` | `mihomo` 可执行文件路径 |
| `GEO_DIR` | `/usr/share/mihomo` | GeoIP / GeoSite 数据目录 |
| `ADMIN_TOKEN` | 自动生成 | 管理员登录令牌（至少 8 位） |
| `COOKIE_SECURE` | `false` | 置于 HTTPS 反向代理后时设为 `true` |

### 本地测试与编译发布到 LXC 108

1. **运行全量单元测试**（本机有 Go 环境可直接 `go test -v ./...`，无本地 Go 环境时可用 Docker）：

```bash
docker run --rm -v "$PWD":/src -w /src golang:1.24-alpine sh -c "go mod tidy && go test -v ./..."
```

2. **静态交叉编译 Linux amd64 二进制并热替换到 PVE LXC 108**（无需把源码传进 108）：

```bash
# 本地或构建机编译静态二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o ./parallel ./cmd/parallel

# 上传到 PVE 并替换 LXC 108 二进制（零源码部署）
scp ./parallel pve:/tmp/parallel
ssh pve '
  pct exec 108 -- rc-service parallel stop
  cat /tmp/parallel | pct exec 108 -- sh -c "cat > /usr/local/bin/parallel && chmod 0755 /usr/local/bin/parallel"
  rm -f /tmp/parallel
  pct exec 108 -- rc-service parallel start
'
```

*(如在 PVE 的 LXC 102 构建机 `/root/containers/parallel` 编译，可使用 `docker build -t parallel-parallel:latest .` 后从镜像提取 `/usr/local/bin/parallel` 并按上述方式替换到 `108`。)*

---

## DNS 与安全注意事项

- **DNS 防污染**：`configgen.go` 默认启用 `enhanced-mode: fake-ip` 与 `respect-rules: true`，国内域名由 `nameserver`（`223.5.5.5`、`119.29.29.29`）直连解析，机场节点域名走 `proxy-server-nameserver`，境外 `fallback` DoH（`1.1.1.1`、`8.8.8.8`）走代理规则，防止旁路直出时 DNS 污染。
- **内网访问控制**：`:9090` 管理面板与 `:7890` 代理端口建议仅在局域网或 VPN 内网中暴露；如需公网暴露代理端口，请在面板设置 `代理账号 / 密码`；若挂载于 HTTPS 反向代理后方，请设置 `COOKIE_SECURE=true`。
