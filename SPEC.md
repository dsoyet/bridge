
# bridge

## 目标

开发一个个人使用的通用交易 Bridge。

统一管理不同券商和交易所的交易连接，
为外部 Python 程序、命令行客户端、
程序化策略及未来的 Trading Harness 提供交易接口。

以现有 Trading Server 为基础进行精简，
优先复用已经验证过的交易核心及网关实现。

不开发完整的交易终端或策略管理平台。

## 参考项目

通过 GitHub 获取并阅读以下项目：

- https://github.com/dsoyet/trade
- https://github.com/dsoyet/strategy-server
- https://github.com/dsoyet/bestmcp
- https://github.com/dsoyet/bestnix

trade 是主要源码参考。

strategy-server 仅用于参考已验证的交易客户端、
RPC 调用及策略执行相关逻辑。

bestmcp 用于核对现有只读数据查询接口。

bestnix 用于核对目标 Python 环境及 Nix 软件包。

不修改任何参考项目。

## 系统架构

Client -> Bridge -> Gateway

Client 可以是：

- 命令行交易客户端。
- 独立 Python 程序。
- 程序化交易策略。
- Trading Harness。
- 只读分析客户端。

Bridge 负责：

- 网关管理。
- 行情订阅及分发。
- OMS 状态管理。
- 交易执行。
- RPC 通信。

Bridge 不执行策略代码。

策略作为独立 Python 程序运行，
可以通过 tmux、uv 或 Nix Python 环境启动。

不实现策略进程管理器。

## 技术约束

- 使用 Python 3.13。
- 使用 vn.py 4.6.0。
- 优先复用 vn.py 官方组件。
- 使用官方 Gateway 及现有经过验证的扩展。
- 使用 vn.py RPC Service。
- 尽可能复用现有 RPC 通信方式。
- 支持 Windows 和 Linux。
- 使用 uv 进行本地开发和测试。
- 提供 Nix 原生软件包封装。
- Linux 生产环境通过 bestnix 部署。
- Windows 生产环境使用原生 Windows Service。
- 应用本身以前台进程方式运行。
- 不实现 daemon 或服务管理框架。
- 不实现 Web、GUI、TUI 或 MCP Server。

## 项目结构

bridge/
├── LICENSE
├── SPEC.md
├── pyproject.toml
├── package.nix
├── config.example.toml
├── src/
│   └── bridge/
│       ├── cli.py
│       ├── config.py
│       ├── server/
│       ├── gateways/
│       └── client/
└── tests/

根据实际代码规模调整模块结构。

不引入非必要的抽象层、插件框架或中间件。

## Gateway

保留原 Trading Server 中已经实现的交易网关：

- CTP。
- SOPT（沪深 ETF 股票期权）。
- QMT。
- IBKR。
- Binance Spot。
- Binance Portfolio Margin。

保留现有经过验证的 Gateway 扩展。

特别注意：

- Binance 使用 vnpy_binance 的 BinanceSpotGateway 和 BinancePortfolioGateway。
  一个 binance 配置用 api_key、api_secret 同时启用两者，保留独立的市场标识、
  账户、权限和同步证据，以及已有历史记录和请求幂等性。
  只开放通过交易保护检查的现货和单向 U 本位交易。币本位和全仓杠杆只读。
  不修改账户持仓模式，不支持的订单语义必须明确拒绝。
  get_wallet_balances 通过官方只读钱包接口查询各钱包和总估值（默认 USDT），
  独立于交易账户权益与 OMS 余额，返回查询状态和时间。
  使用 dsoyet/vnpy_binance fork。Gateway 负责签名、连接安全、市场路由、
  订阅与退订、交易所规则和标识转换、权益与持仓模式、订单结果分类、
  钱包、行情及资金流水的获取和转换，并在重连后重新查询。
  Bridge 保留配置展开、权限和交易范围、账户归属、快照批次确认、租约、
  请求幂等、结果核对、恢复日志、SQLite 和历史覆盖证据。
  失败、过期或未完成的查询不能确认为空快照。
- QMT 的 CFQuant 接入。
- 使用 dsoyet/vnpy_ib，网关负责 TWS 连接、账户选择和单一账户订阅、
  按币种转换、下载结束确认、行情恢复、合约解析、客户号与委托归属、
  成交及委托回报。刷新不得覆盖下载中的账户，发出请求不代表已同步。
- 使用 dsoyet/vnpy_ctp，网关负责柜台认证、登录、交易日、合约、
  查询流控及批次、账户、持仓、平今平昨规则、手续费和委托回报。
  柜台错误、过期或不完整批次不可确认为空持仓。
- Windows 使用独立可选依赖 dsoyet/vnpy_sopt（kind = "sopt"），便携包包含原生
  行情与交易库，示例默认禁用。网关负责认证、登录、交易日、合约、行情、
  账户权益和可用资金、权利仓与义务仓、查询批次、委托成交及断线重同步。
  只接受当前完整成功批次，空账户无效。当日委托、成交分别查询确认后才允许交易。
  成交覆盖范围仅确认当前交易日，更早记录仅为本地已观测历史。复用现有 RPC 和只读接口，
  交易账户绑定 SOPT_PRIMARY，仅支持普通 ETF 期权 DAY 限价开平仓。
  按网关规则检查资金、可平量，保留幂等与结果核对。无确认结果不得视为拒单。
  不新增行权、组合交易或证券锁定。
- Bridge 负责账户与网关绑定、交易授权、资金及持仓可用量检查、
  不确定结果核对、快照发布与新鲜度、执行历史和持久化。
  网关只重试只读查询或明确可重试的认证，不因断线或超时重发交易。
- 各网关原有的交易参数和交易所规则。
- Post Only、Reduce Only、Time In Force。
- 手续费及资金流水查询。

不重新实现券商或交易所已经提供的 SDK。

不引入未使用的交易网关。

通过 Python optional dependencies 和 Nix 参数
按主机角色选择所需网关。

未启用的网关不加载其 SDK。

## Bridge Server

使用 vn.py MainEngine、EventEngine 和 OMS
作为核心运行时。

每个 Bridge 实例可以同时管理多个 Gateway。

保留：

- 自动连接。
- 连接状态。
- 断线恢复。
- 账户同步。
- 持仓同步。
- 合约同步。
- 委托及成交同步。
- 事件分发。
- 行情订阅管理。
- 正常启动及停止。

保留现有多网关数据归属修复，
防止不同网关的合约、账户和委托互相覆盖。

保留快照与实时事件之间的一致性处理。

保留行情订阅共享、租约及自动回收机制，
避免多个客户端重复创建无限制的行情订阅。

不能将尚未同步、断线或过期的数据
解释为零持仓、零资金或零成交。

## RPC

统一交易客户端的 RPC 使用方式。

保留 vn.py 原生 RPC 的查询和事件分发能力。

复用现有已验证的交易执行通道，
合并重复的交易入口。

保留以下查询能力：

- 服务端状态。
- 网关名称及状态。
- 网关交易能力。
- 账户资金。
- 当前持仓。
- 历史委托。
- 活动委托。
- 历史成交。
- 合约信息。
- 实时行情。
- 历史行情。
- 手续费及资金流水。
- 行情及历史数据覆盖状态。

保留以下交易能力：

- 提交委托。
- 撤销指定委托。
- 查询委托执行状态。

优先保持 bestmcp 已有只读 RPC 接口兼容。

删除仅服务于旧 MCP 交易审批流程的 RPC 接口。

不重新设计一套未经验证的 RPC 协议。

不使用 HTTP REST、WebSocket、gRPC 或消息中间件。

RPC 仅用于本机及可信私网，
不直接暴露到公网。

查询与交易执行保持明确的调用边界。

bestmcp 只使用查询接口，
不得依赖其自身工具过滤作为唯一交易权限限制。

## 交易执行

Bridge 是唯一实际连接交易网关、
提交及撤销委托的入口。

所有交易客户端统一使用同一套执行逻辑。

保留现有已经验证的：

- 账户及网关归属校验。
- 合约校验。
- 价格和数量精度校验。
- 交易所规则。
- 网关连接及同步状态检查。
- 交易执行开关。
- 委托请求标识及去重。
- 委托及成交状态核对。
- 不确定交易结果处理。

收到委托编号不代表委托成交。

请求超时不代表报单失败。

对于结果不确定的报单或撤单，
必须先查询并核对实际委托及成交状态，
不能自动重复提交。

不因精简而删除上述交易正确性保障。

默认不启用真实交易。

真实交易由用户在 Bridge 配置中明确启用。

不迁移旧 MCP 的：

- OAuth 身份管理。
- Scope 分级。
- 交易预览审批流程。
- 审批摘要。
- 审批有效期。
- Web 交易确认流程。
- MCP 专用交易接口。

仅保留业务正确性确实需要的交易记录及状态。

## Client SDK

提供通用 Python Client SDK。

Client 通过 RPC 访问 Bridge，
不直接登录交易所或券商。

Client 不需要安装任何交易网关插件。

提供：

- 连接及关闭。
- 服务器状态查询。
- 网关查询。
- 账户查询。
- 持仓查询。
- 委托查询。
- 成交查询。
- 合约查询。
- 行情查询及订阅。
- 资金流水查询。
- 提交及撤销委托。
- 接收行情、委托及成交事件。

建议使用简单的接口形式：

from bridge import Client

with Client("ovh") as client:
    print(client.get_accounts())
    print(client.get_positions())

接口具体设计以现有 RPC 能力为准。

使用 vn.py 原生的数据对象及枚举，
避免重复定义交易数据模型。

允许客户端使用多个 Bridge 实例。

明确区分不同实例及 Gateway，
不猜测交易路由。

Client 支持自动恢复连接及重新获取快照。

Client 不自动重试结果不确定的交易请求。

保留 strategy-server 中有价值的客户端逻辑。

不迁移整个 Strategy Server。

不要求策略继承复杂的基类。

不实现策略注册、策略安装、
策略编排或策略生命周期管理。

## CLI

提供统一的 bridge 命令。

服务端：

- bridge serve
- bridge doctor

客户端：

- bridge status
- bridge gateways
- bridge accounts
- bridge positions
- bridge contracts
- bridge orders
- bridge trades
- bridge quote
- bridge income
- bridge order submit
- bridge order cancel

支持选择目标 Bridge 实例及 Gateway。

交易命令必须明确指定必要的交易参数，
不得猜测账户、标的、价格、数量及买卖方向。

查询结果默认使用简洁的终端文本或表格。

支持 JSON 输出，方便其他程序及 Agent 调用。

优先使用 Python argparse 或标准库。

不引入交互式终端框架。

服务启动、停止及重启由操作系统负责。

不在 CLI 中重复实现 systemd 或 Windows SCM。

## 策略运行

策略是独立的 Python 程序。

通过 Client SDK 访问 Bridge。

用户自行决定策略的：

- 启动。
- 停止。
- 参数。
- 运行环境。
- 状态持久化。
- 日志。
- 交易逻辑。

提供少量单文件示例作为 Client SDK 的使用说明。

示例只使用模拟 Gateway 和模拟数据。

不将策略代码发送到 Bridge 执行。

不默认自动重启策略。

不因策略退出而自动撤单、平仓或重新提交委托。

## 配置

使用 TOML 配置文件。

配置内容包括：

- Bridge 实例名称。
- RPC 监听地址及端口。
- Client 的 Bridge 连接地址。
- 启用的 Gateway。
- Gateway 业务配置及凭据。
- 是否启用真实连接及交易。
- 数据目录。
- 日志配置。
- 必要的超时及资源限制。

服务端和客户端分别使用实际所需的配置。

Client 配置中不包含柜台及交易所账户凭据。

业务凭据直接以明文保存在服务端 TOML 配置文件。

不实现凭据加密、环境变量替换、
外部凭据文件引用、systemd LoadCredential
或第三方密钥管理集成。

通过操作系统文件权限保护配置文件。

真实配置不进入源码仓库及 Nix Store。

提供完整的 config.example.toml，
只包含示例值，不包含真实凭据。

## 数据持久化

复用现有 Trading Server 的必要数据持久化逻辑。

保留：

- OMS 恢复所需状态。
- 历史委托及成交。
- 资金流水。
- 必要的交易请求及执行记录。
- 必要的网关恢复状态。

优先使用现有 SQLite 和必要的本地文件。

不重复建立交易数据库。

不引入 Redis、PostgreSQL 或外部数据库服务。

不保存能够从现有数据可靠推导出来的重复状态。

不为了减少代码量删除交易历史或恢复信息。

核对旧 Trading Server 的持久化数据格式，
保持兼容或提供明确的迁移方案。

不读取、修改或迁移实际生产数据。

## Windows 和 Linux

Bridge 以前台进程方式运行。

支持正常处理 Ctrl+C 及操作系统停止信号。

退出时正确释放：

- Gateway 连接。
- RPC 连接。
- 行情订阅。
- 后台线程。
- 数据库连接。

Linux 使用 SIGTERM 正常退出。

Windows 需要兼容实际使用的 vn.py、
ZeroMQ 及 Python 事件循环。

保留 CFQuant、CTP 和 SOPT 的 Windows 平台适配逻辑。

Windows 生产环境由 Shawl 或 Windows SCM 管理。

Linux 生产环境由 systemd 管理。

不在应用源码中实现平台专用服务安装器。

## Nix 封装

提供 package.nix。

使用 buildPythonApplication 封装 bridge。

优先使用 Nixpkgs 和 bestnix 已有软件包。

按实际需要复用：

- vnpy。
- vnpy-rpcservice。
- vnpy-ib。
- ibapi。
- vnpy-binance。
- vnpy-rest。
- vnpy-websocket。

根据主机角色选择交易网关依赖。

Linux 不引入不需要的 Windows 专用网关。

Client 环境不需要任何真实交易网关插件。

不引入 Qt、PySide、PyTorch 或 CUDA。

不重复封装 Nixpkgs 或 bestnix 已有的兼容依赖。

NixOS 主机配置及 systemd 服务由 bestnix 管理。

不将部署脚本、主机配置及凭据管理迁移到 bridge。

## 不实现的功能

- Web 界面。
- Qt GUI。
- TUI。
- MCP Server。
- OAuth。
- OIDC。
- JWT。
- 多租户。
- 交易审批平台。
- 策略管理平台。
- 策略进程管理。
- 在线代码编辑。
- AI Agent。
- Trading Harness。
- 回测平台。
- 独立行情数据库。
- 自动部署系统。

## 开发流程

首先获取参考仓库，
阅读现有源码、测试、文档及许可证。

记录参考项目的实际 Git commit。

从 trade 现有实现中提取必要模块。

优先删除无用功能及重复架构，
而不是重写已经验证过的实盘交易逻辑。

检查 vn.py 4.5.0 至 4.6.0 的兼容性。

复用仍有价值的旧项目测试。

使用 uv 在 Windows 开发环境运行测试。

在具备正确项目挂载和锁定依赖的 Linux Nix 环境中，
验证 package.nix 的实际构建。

不擅自更新 bestnix 的 flake.lock。

## 验收

所有交易功能使用模拟 Gateway、模拟账户、
模拟行情及模拟上游响应进行测试。

至少验证：

- 单个及多个 Gateway 初始化。
- Gateway 独立连接及异常处理。
- 账户和持仓同步。
- 委托及成交记录。
- RPC 查询及事件分发。
- Client 多实例连接。
- 断线重连及快照恢复。
- 行情订阅共享及释放。
- 委托提交及撤销。
- 重复请求去重。
- 交易结果不确定时的处理。
- 未启用交易时拒绝交易。
- bestmcp 只读接口兼容性。
- 运行状态及历史数据恢复。
- Windows 和 Linux 正常退出。
- CLI 及 JSON 输出。
- Nix 软件包构建及运行依赖检查。

不能以减少测试数量或降低断言要求
作为重构完成的标准。

未完成的真实环境验证必须明确记录。

## 禁止事项

- 不连接生产服务器。
- 不登录真实券商或交易所账户。
- 不执行真实交易。
- 不修改参考仓库。
- 不部署生产服务。
- 不读取真实配置及凭据。
- 不自动修改生产数据。
- 不更新 bestnix 的 flake.lock。
- 不自动提交或推送 Git 变更。
- 不增加 SPEC 未要求的功能。

## 完成报告

报告以下内容：

- 保留的原有功能。
- 删除及简化的模块。
- RPC 接口及 Client SDK 接口。
- CLI 命令列表。
- Python 运行依赖。
- 旧数据兼容性。
- Windows 测试结果。
- Linux Nix 构建及测试结果。
- 尚需真实环境验证的事项。
- 新旧项目的代码行数对比。
