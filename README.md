# ds-tunnel

面向 DeepSeek API 的 **Rust 反向隧道 + 流式 HTTPS 代理**，目标是尽量贴近 VS Code Server / Remote-SSH 那种「后台常驻、自动恢复、一条命令管理、看得到状态和日志」的体验。

旧版由 `tunnel.sh` + `ds-proxy.py` 组成：

- `python3 ds-proxy.py 9000`：ThreadingHTTPServer 写死的 HTTP→HTTPS 转发；
- `ssh -NT -R 18900:127.0.0.1:9000 -p 22 user@your-server`：一次性反向隧道；
- `nohup` + PID 文件管理，断线/崩溃不会重连，PID 文件残留会挡住重启，SSE 响应被 4KB 缓冲。

`ds-tunnel` 把这些收进 **一个常驻 Rust 二进制**：

```
本地 127.0.0.1:9000  ──( 常驻 Rust 代理，流式转发 )──▶  https://api.deepseek.com
        ▲
        │ ssh -R 127.0.0.1:18900:127.0.0.1:9000
        │ （子进程监督 + 自动重连 + 指数退避）
远端 127.0.0.1:18900（服务器上直接访问即可）
```

## 相比旧脚本的改进

| 方面 | 旧版 tunnel.sh / ds-proxy.py | ds-tunnel (Rust) |
| --- | --- | --- |
| 后台运行 | `nohup`，终端关闭/重启后无管理 | `start` 守护化 + `status`/`stop`/`restart`/`logs` |
| SSH 隧道 | 断了就没了，PID 文件残留挡启动 | 守护进程监督 `ssh` 子进程，退出自动重连，指数退避，记录重启次数和最后错误 |
| 代理进程 | 同样无监督 | 与守护进程同生命周期、错误自动重启 |
| HTTP 转发 | 阻塞 `read(4096)`，SSE/流式输出被缓冲 | Hyper + Tokio 全异步，请求/响应体流式透传，SSE 实时输出 |
| 上游连接 | 每个请求重新 TLS 握手 | TLS 连接池、HTTP/1.1 + HTTP/2、keep-alive |
| 并发模型 | 每连接一个 Python 线程 | Tokio 多线程异步任务，低内存高并发 |
| 状态可观测 | 只能 tail 日志 + kill -0 | Unix 控制 socket，`status` 展示 PID/uptime/请求统计/隧道重启次数/最近错误 |
| 配置 | 写死在脚本里 | `~/.config/ds-tunnel/config.toml`，`init` 生成 |
| 开机/常驻 | 无 | `service install` 生成 systemd --user unit |
| 安全 | SSH 无 BatchMode，可能卡密码提示；远端端口未显式绑 loopback | `BatchMode=yes`、显式 `-R 127.0.0.1:...`、控制 socket 0600、状态文件 0600 |
| 日志 | 每次启动覆盖 `.ds_*.log` | `~/.local/state/ds-tunnel/daemon.log` 追加 + 10MB 轮转，`logs -f` 跟随 |

## 构建 / 安装

需要 Rust 工具链（stable）：

```bash
git clone https://github.com/zqaking/ds-tunnel.git
cd ds-tunnel

# 方式一：编译 release 并安装到 ~/.local/bin/ds-tunnel
./install.sh

# 方式二：手动编译
cargo build --release
# 产物: target/release/ds-tunnel
```

> 国内网络可复制 `.cargo/config.toml.example` 为 `.cargo/config.toml`，启用 `rsproxy.cn` 稀疏镜像加速依赖下载。

安装脚本会输出下一步提示，也可以手动安装：

```bash
mkdir -p ~/.local/bin
cp target/release/ds-tunnel ~/.local/bin/
# 确保 ~/.local/bin 在 PATH 中
```

## 使用

默认端口/目标为：

- 本地监听 `127.0.0.1:9000`
- 转发目标 `https://api.deepseek.com`
- 远端监听 `127.0.0.1:18900`

SSH 目标需要通过 `ds-tunnel init` 后编辑配置（默认占位是 `user@your-server:22`）。

```bash
# 生成可编辑配置
ds-tunnel init

# 编辑 ~/.config/ds-tunnel/config.toml，填入你的 ssh_host / ssh_port 等

# 启动后台守护进程（自动带自动重连 + 健康管理）
ds-tunnel start

# 查看状态：代理/隧道/统计/最近错误
ds-tunnel status

# 实时跟日志
ds-tunnel logs -f

# 重启 / 停止
ds-tunnel restart
ds-tunnel stop
```

在远端服务器上即可访问：

```bash
curl http://127.0.0.1:18900/v1/models ...
# 或把应用（例如 opencode）的 base_url 设为 http://127.0.0.1:18900
```

## 配置

`~/.config/ds-tunnel/config.toml`（`ds-tunnel init` 会生成）：

```toml
listen_host = "127.0.0.1"
listen_port = 9000
target = "https://api.deepseek.com"

remote_bind_host = "127.0.0.1"
remote_port = 18900

# 改成你的 SSH 目标（user@host 或 ~/.ssh/config 中的 Host 别名）
ssh_host = "user@your-server"
ssh_port = 22
# ssh_identity_file = "/home/you/.ssh/id_rsa"
ssh_extra_args = []

ssh_connect_timeout_secs = 10
ssh_server_alive_interval_secs = 15
ssh_server_alive_count_max = 3
max_backoff_secs = 30
log_requests = true
```

也支持 `--config /path/to/config.toml` 或环境变量 `DS_TUNNEL_CONFIG` 指定配置文件。

> 远端端口默认只绑定 `127.0.0.1`，仅目标服务器本机可访问，适合 opencode 等本机进程。如果应用运行在容器内，需要容器 host 网络模式，或自行把 `remote_bind_host` 改为 `0.0.0.0`（注意暴露风险）。

## 状态文件、日志与 socket

都在 `~/.local/state/ds-tunnel/`（遵循 `XDG_STATE_HOME`）：

- `daemon.log`：守护进程、代理请求、SSH 输出日志
- `state.json`：运行状态快照，供诊断
- `control.sock`：CLI 与守护进程之间的控制 socket（0600）

配置文件默认位于 `~/.config/ds-tunnel/config.toml`（遵循 `XDG_CONFIG_HOME`）。

## 与 systemd --user 集成（可选）

不装 systemd 也能用 `ds-tunnel start` 常驻；如果希望开机自启并由 systemd 管理：

```bash
ds-tunnel service install
systemctl --user daemon-reload
systemctl --user enable --now ds-tunnel
# 查看 journal 日志
journalctl --user -u ds-tunnel -f
```

> 注意：systemd 管理时使用前台模式 `ds-tunnel run`，此时不要再执行 `ds-tunnel start`；两者会抢同一个控制 socket，后者会提示已在运行。单元使用 `Restart=on-failure`，`ds-tunnel stop` 触发正常退出后不会被 systemd 重新拉起。

## 项目结构

```
src/
  main.rs     入口，解析 CLI
  cli.rs      子命令实现（init/start/stop/restart/status/logs/service/run）
  daemon.rs   常驻守护进程、Unix 控制 socket、信号处理、组件监督
  proxy.rs    Hyper 流式 HTTPS 反向代理 + 自动重启监督
  tunnel.rs   OpenSSH 反向隧道子进程监督 + 指数退避重连
  config.rs   配置结构、SSH 参数构造、校验
  paths.rs    XDG 配置/状态/日志/socket 路径
  state.rs    运行状态、统计、控制协议类型
  logging.rs  带时间戳日志与 tail 辅助
```

## 说明：为什么用 Rust

对当前这个场景，Rust 带来的主要不是「跑分」，而是：

1. **流式转发正确且低延迟**：异步 Hyper 直接把请求/响应 body 作为数据流透传，SSE 分片一到就写出，不会被 Python 阻塞读取攒满缓冲区；
2. **连接复用与 HTTP/2**：上游 TLS 连接池复用，长连接/并发请求开销远低于 Python 的每请求 `urlopen`；
3. **常驻可靠性**：单二进制、无解释器依赖，tokio 任务管理代理与 SSH 子进程，内存占用小，适合长期挂在后台；
4. **工程体验**：类型化配置、状态机、控制协议，CLI 一条命令完成 VS Code 式的后台管理体验。

## License

MIT，见 [LICENSE](LICENSE)。
