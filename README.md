# Parallel

基于 Go + [mihomo](https://github.com/MetaCubeX/mihomo) 的轻量级单端口多节点并行代理网关。局域网设备只需配置一个混合代理端口（默认 `:7890`，同时支持 HTTP / SOCKS5），即可按流量场景自动分发至多个节点并行加速。

## 特性

- **单端口多节点并行**：对外暴露统一的 HTTP / SOCKS5 混合代理端口（默认 `:7890`），客户端无需切换节点。
- **场景化智能分流**：
  - 国内流量及私有网段自动直连（`DIRECT`）。
  - 视频流量（YouTube / Twitch / Emby 等）采用 `round-robin` 连接级轮询并行加速。
  - 流媒体与 AI 服务（Netflix / Disney+ / OpenAI / Claude 等）自动筛选已解锁节点并稳定出口 IP。
  - 日常境外流量按目标域名 `consistent-hashing` 并行分流，兼顾并发与会话粘性。
- **自动探测与防抖调度**：支持定时延迟探测、吞吐测速、流媒体解锁检测、连续失败熔断、迟滞粘性保留与变更检测热重载。
- **内置 Web 管理面板**：默认监听 `:9090`，支持 Clash YAML / Base64 订阅导入、节点监控、手动测速与访问认证。
- **轻量易部署**：纯 Go 控制面配合内置 `mihomo` 内核，支持 Docker Compose 一键启动。

## 快速开始

### 桌面客户端（macOS / Windows / Linux）

可直接前往 [GitHub Releases](https://github.com/efwfe/parallel/releases) 下载对应平台的桌面安装包（内置 `mihomo` 内核与 Geo 数据，开箱即用）：

- **macOS (`arm64` / `amd64`)**：打开 `parallel-desktop-darwin-*.dmg`，将 `Parallel.app` 拖入「应用程序」文件夹。
  > 由于 GitHub Actions 构建产物未经过 Apple 付费开发者证书公证，首次打开若提示「无法验证开发者」或「已损坏」，请在终端执行一次以下命令解除隔离属性即可正常打开：
  > ```bash
  > xattr -cr /Applications/Parallel.app
  > ```
- **Windows (`amd64`)**：解压 `parallel-desktop-windows-amd64.zip`，直接双击运行 `parallel-desktop.exe`。
- **Linux (`amd64` / `arm64`)**：解压 `parallel-desktop-linux-*.tar.gz`，运行 `./parallel-desktop`。

### Docker Compose 部署

```bash
# 设置管理令牌（至少 8 位）；如不设置，首次启动将自动生成并写入 ./data/admin_token
export ADMIN_TOKEN="请替换为你的强随机管理令牌"

# 容器内以 UID 100 运行，需确保数据目录可写
mkdir -p data && chown -R 100:101 data

docker compose up -d --build
```

### 客户端接入

- **Web 管理面板**：`http://<服务器IP>:9090`
- **代理地址**：`<服务器IP>:7890`（同时支持 HTTP / HTTPS / SOCKS5）

### HTTP API 调度控制

除 Web 面板的 Cookie 会话外，所有 `/api/*` 管理与调度接口均支持通过 `Authorization: Bearer <ADMIN_TOKEN>` 直接调用（无需 Cookie 或 `X-CSRF-Token`）：

- `GET /api/nodes/fastest`：获取当前主动维护的最快下载节点（支持 `format=json|text`、`region=HK|JP|TW|SG|US|ALL`、`limit=1..20`、`minSpeed=<Mbps>`、`unlock=netflix|disney|any|all`、`includeConfig=true`）；后台测速数据会自动同步并复用于视频/流媒体/日常代理池
- `GET /api/schedule`：查看当前各并行池节点、`overrides` 固定配置、调度模式（`auto` / `pinned`）与探测状态
- `POST /api/schedule/pools`：固定指定池的节点列表（传 `[]` 可清除该池固定配置并恢复自动调度）
- `POST /api/schedule/reset`：恢复自动调度（默认重置全部，也可传 `{"pool":"video|streaming|general|all"}`）
- `POST /api/schedule/rebalance`：立即重新计算并热重载代理池（可选 `{"probeLatency":true}` 先执行一轮延迟探测）

示例：

```bash
# 获取当前最快的下载节点（JSON，包含速度、延迟、所属代理池与主动维护状态）
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" http://127.0.0.1:9090/api/nodes/fastest

# 仅获取节点名称（纯文本，适合脚本调用）；可按地区筛选、指定数量或附带原始节点配置
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" "http://127.0.0.1:9090/api/nodes/fastest?format=text"
# 按地区、最低带宽或解锁条件筛选最快节点，或附带原始配置
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" "http://127.0.0.1:9090/api/nodes/fastest?region=HK&minSpeed=50&unlock=netflix&limit=3&includeConfig=true"

# 若配置了 DOWNLOAD_PROXY_PORT（如 7895），外部下载工具可直接走最快下载专用端口
curl -fsSL -x http://127.0.0.1:7895 https://example.com/large-file.iso -o large-file.iso

# 查看当前调度状态
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" http://127.0.0.1:9090/api/schedule

# 固定视频池与流媒体池节点
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"video":["HK-01","HK-02"],"streaming":["JP-01"]}' \
  http://127.0.0.1:9090/api/schedule/pools

# 恢复全部代理池为自动调度
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://127.0.0.1:9090/api/schedule/reset
```

## 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `DATA_DIR` | `/data` | 状态文件 `state.json` 与 `mihomo` 配置工作目录 |
| `PROXY_PORT` | `7890` | 对外混合代理端口（HTTP + SOCKS5） |
| `WEB_PORT` | `9090` | Web 管理面板端口 |
| `BIND_ADDR` | `0.0.0.0` | Web 管理面板监听地址 |
| `MIHOMO_BIN` | `/usr/local/bin/mihomo` | `mihomo` 可执行文件路径 |
| `GEO_DIR` | `/usr/share/mihomo` | GeoIP / GeoSite 数据目录 |
| `ADMIN_TOKEN` | 自动生成 | 管理员登录令牌（至少 8 位） |
| `COOKIE_SECURE` | `false` | 置于 HTTPS 反向代理后方时设为 `true` |
| `SPEED_PROBE_INTERVAL_MINUTES` | `30` | 后台主动下载测速维护间隔（分钟，设为 `0` 禁用定期主动测速，支持在 Web 设置动态修改） |
| `DOWNLOAD_PROXY_PORT` | `0` | 可选专用最快下载混合代理端口（`0` 关闭，支持在 Web 设置动态修改） |
| `SPEED_TEST_URLS` | 内置多源 | 可选自定义测速 URL（逗号分隔，按顺序故障转移，支持在 Web 设置动态修改） |

## 本地开发与构建

```bash
# 运行单元测试
go test ./...

# 编译二进制（需自行准备 mihomo 内核及 Geo 数据）
go build -o parallel ./cmd/parallel
```

## 安全建议

- 建议仅在局域网或 VPN 内网中暴露 `:9090` 管理面板与 `:7890` 代理端口。
- 如需在公网暴露代理端口，请在 Web 管理面板中配置代理账号与密码。
- 若通过 HTTPS 反向代理访问 Web 管理面板，请将 `COOKIE_SECURE` 设为 `true`。

## 致谢

- [MetaCubeX/mihomo](https://github.com/MetaCubeX/mihomo)

## 许可证

本项目基于 [MIT License](./LICENSE) 开源。

