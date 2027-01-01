# hermes-qq-onebot

QQ OneBot v11 平台适配器插件，为 [Hermes Agent](https://github.com/NousResearch/hermes-agent) 添加 QQ 支持。

基于 NapCatQQ / go-cqhttp / Lagrange.OneBot / LLOneBot 等 OneBot v11 兼容实现。

## 架构

```
QQ 客户端 ←→ OneBot 实现 (NapCat/go-cqhttp)
                  ↓ WebSocket (事件) + HTTP (API，可选)
             QQ 适配器插件 (hermes-qq-onebot)
```

- **WebSocket**：必须，用于接收事件和发送 API 调用
- **HTTP API**：可选但推荐开启，便于调试（curl 即可调用）、长程任务不受 WS 超时限制、`get_file` 等操作更稳定

## 支持的功能

- 私聊 / 群聊消息收发
- @提及检测
- 关键词触发（`mention_patterns`，群聊中匹配关键词即回复，类似 Telegram）
- 群语音唤醒（可选，支持 QQ 原生识别和并行的外部语音转写）
- 图片、语音、文件收发
- 回复消息
- emoji 表情回应（群聊）和戳一戳（私聊）
- 长消息自动拆分 + 合并转发（群聊，避免刷屏）
- 正向 WebSocket (Hermes → LLBot) + 反向 WebSocket (LLBot → Hermes)
- 用户授权（通过网关层 `QQ_ONEBOT_ALLOWED_USERS` 环境变量统一管理）
- HTTP API 独立通道 (可与 WS 并用)
- 消息去重
- 用户黑名单拦截（支持配置 `blacklist_file`，从文件动态读取并支持热加载，无需重启）

## 安装

升级已有插件前请先备份插件目录和配置。需要热重载时，同步更新与 `__init__.py` 同级的 `adapter.py`、`qqonebot.py` 和 `plugin.yaml`，确保正在运行的 Hermes 环境中已安装 `pypinyin==0.55.0`。从本地源码安装请看[手动安装](#手动安装)。以下命令安装远程仓库的版本。

```bash
hermes plugins install Xyanxhu/hermes_qq_onebot --enable
```

安装完成后，插件会提示输入 `QQ_ONEBOT_WS_URL` 环境变量（可选，留空使用 config.yaml 配置）。

## 配置

在 `~/.hermes/config.yaml` 中添加：

```yaml
platforms:
  qqonebot:
    enabled: true
    extra:
      # OneBot HTTP API 地址（可选，推荐开启）
      http_api_url: "http://127.0.0.1:5700"
      # WebSocket 反向模式（推荐，adapter 起 server 等 OneBot 连上来）
      reverse_mode: true
      reverse_host: "0.0.0.0"
      reverse_port: 6700
      # 正向模式（adapter 主动连 OneBot）
      # ws_host: "127.0.0.1"
      # ws_port: 3001
      # ws_path: "/onebot/v11/ws"
      access_token: ""
      show_qq_id: false         # 在 user_name 里附带 QQ 号，如 用户名(123456)
      blacklist_file: "~/.hermes/qq_blacklist.txt"  # 黑名单文件路径，一行一个QQ号，支持 # 注释，动态热加载无需重启
      # 群聊关键词触发（正则，不区分大小写），匹配到即触发回复（不需要 @）
      # 支持字符串或列表，也可用环境变量 QQ_MENTION_PATTERNS=芙芙,帮我
      # mention_patterns:
      #   - "芙芙"
      #   - "帮我"
```

## 群语音唤醒

把下面的配置合并到已有的 `platforms.qqonebot.extra` 下，与 `mention_patterns` 或 `connections` 同级。多账号共用这些设置，各自通过收到消息的连接识别和回复。支持平台热重载的 Hermes 可以在依赖就绪后单独重建 QQ 适配器，期间 QQ 会短暂重连。若旧进程无法加载新依赖，或当前版本不支持平台热重载，请等任务结束后重启网关。

```yaml
# 复用已有的用户白名单。已有 QQ_ONEBOT_ALLOWED_USERS 时无需重复填写。
# allowed_qq_ids: "用英文逗号分隔的用户 QQ 号"
# 所有群统一生效。白名单为空、发件人不在名单中或被拉黑时，两路都不识别。

# 群语音唤醒总开关。省略时默认关闭，设为 true 即可使用 QQ 原生识别。
voice_wake_enabled: true

# QQ 原生识别的超时秒数，默认 10。两路超时都必须大于 0 且小于 60。
voice_wake_timeout: 10

# 是否按无声调拼音匹配语音别名。默认 false，沿用原有的全文字面匹配。
# true 时只在句首、停顿标点后或这些位置的“你好、喂、嗨、嘿”之后匹配称呼。
# 例：“你好，艾米斯”能唤醒，“我想聊聊恋爱迷思”不会因“爱迷思”而唤醒。
voice_wake_pinyin: true

# 模糊音匹配默认关闭。开启后需同时启用 voice_wake_pinyin，只将完整音节 si 和 shi 视为相同。
# 例如“爱丽诗在吗”能唤醒“爱丽丝”。若称呼末字为“是”，模糊匹配要求后面有停顿标点或已到句尾，
# 避免“艾米是我的朋友”误唤醒“爱弥斯”。精确匹配不受此限制。
voice_wake_fuzzy: false

# 只填语音称呼，不写正则。每种读音填一个代表词即可，也可写成 YAML 列表。
# 爱弥斯（ai mi si）覆盖艾米斯、艾蜜斯等。爱丽丝（ai li si）覆盖艾莉丝、艾丽斯等。
# 如果常聊到爱丽丝这个角色，可以删掉第二个别名，避免把句首提及当成呼唤。
# 支持顿号、中英文逗号和分号、竖线、换行。忽略空项、重复项、空格和常见标点。
voice_wake_aliases: "爱弥斯、爱丽丝"

voice_stt:
  external:
    # 外部 API 默认关闭。false 时只用 QQ 原生识别，不取转码音频，也不上传。
    # true 时两路同时开始，先命中唤醒词的结果生效，同一账号对同一条消息只回复一次。
    # 开启前请确认允许把白名单用户的群语音交给该服务。未命中唤醒词的语音也可能上传并计费。
    enabled: false

    # 目前仅支持 OpenAI 兼容的音频转写接口。
    provider: openai_compatible

    # 填写可信服务的 HTTPS 根地址，例如 https://speech.example.com/v1。
    # 适配器自动追加 /audio/transcriptions，不跟随重定向。
    base_url: ""

    # 只填环境变量名。请在运行 Hermes 网关的环境中设置对应密钥，不要把密钥写进 YAML。
    api_key_env: QQ_VOICE_STT_API_KEY

    # 填写服务商提供的语音转文字模型名。
    model: ""

    # 外部识别的总超时秒数，包含 OneBot 转码和 API 请求，默认 15。
    timeout: 15
```

两路识别共用同一套唤醒词。原有的 `mention_patterns` 仍按正则匹配，语音别名不会触发文字消息。拼音只用于判断是否唤醒，发给 Hermes 的仍是识别原文。拼音匹配需要在 Hermes 的 Python 环境中安装 `pypinyin==0.55.0`。缺少这个依赖时会记录警告，语音别名只匹配原字。

只有未被 @ 或文字唤醒、且配置了唤醒词或别名的群语音才进入识别。原生通道调用 `fetch_ptt_text`。外部通道需要 `httpx>=0.27,<1` 和支持 `get_record` 转 MP3 并返回 `data.base64` 的 OneBot（如 NapCat 4.18.6）。只使用接收连接返回的音频，限制为 4 MiB，不读取消息里的本地路径或下载链接。

外部服务缺少配置或密钥时不上传。两路独立运行，任一路失败或未命中都不影响另一路。首次命中后取消仍在等待的任务，已发出的请求可能仍会计费。两路都未命中时保持静默。命中后保留原始转写文字，语音不能执行 `/approve` 等网关命令。私聊、手打命令、@ 和文字唤醒仍走原有流程。

## 环境变量（可选）

```bash
QQ_ONEBOT_WS_URL=ws://127.0.0.1:3001/onebot/v11/ws  # 正向模式
QQ_ONEBOT_ALLOWED_USERS=123456,789012                 # 允许的 QQ 号
QQ_ONEBOT_ALLOW_ALL_USERS=false                       # 允许所有用户
QQ_ONEBOT_BLACKLIST_FILE=~/.hermes/qq_blacklist.txt   # 黑名单文件路径，动态热加载
QQ_HOME_CHANNEL=qq_group_123456789                    # 默认发送目标
```

## 卸载

```bash
hermes plugins remove qqonebot
```

## 文件说明

```
hermes-qq-onebot/
├── qqonebot.py            # QQ 适配器主文件
├── plugin.yaml            # 插件声明
├── __init__.py            # 导出 register
├── adapter.py             # 注册到 platform_registry
├── README.md
└── ...
```

## 手动安装

使用默认的 Hermes 目录时，在本仓库根目录执行以下命令。自定义配置目录时请替换插件目标路径。

```bash
# 1. 在包含本版 qqonebot.py 的仓库根目录执行，使用 Hermes 的 Python 环境
source ~/.hermes/hermes-agent/venv/bin/activate

# 2. 复制到 hermes plugins 目录
mkdir -p ~/.hermes/plugins/qqonebot
cp qqonebot.py plugin.yaml __init__.py adapter.py ~/.hermes/plugins/qqonebot/

# 3. 安装依赖。仅开启外部语音识别时需要 httpx
uv pip install --python "$(command -v python)" websockets pypinyin==0.55.0
# uv pip install --python "$(command -v python)" 'httpx>=0.27,<1'

# 4. 启用插件
hermes plugins enable qqonebot

# 5. 重启 gateway
hermes gateway restart
```
