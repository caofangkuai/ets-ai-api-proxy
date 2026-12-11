# ets-ai-api-proxy

把讯飞 ETS 的 `gpt_session` gRPC 接口反代为 **OpenAI 兼容 API**，可以通过 `model` 参数选择 `deepseek` 或 `chatgpt` 两个模型标识。

> 仅用于学习、研究和接口调试。`chatgpt` 实际映射到 `ETS60_COM_COMPOSITION_COMMENT` 作文点评模板，并不是 OpenAI 官方接口。

## 功能

- `GET /v1/models`：列出可用模型
- `POST /v1/chat/completions`：OpenAI Chat Completions 格式
- 支持 `stream: true` 的 SSE 流式输出
- 把 OpenAI 的 `messages` 历史转换成上游的 `dialogHis`，支持多轮上下文
- 自动获取并缓存鉴权 token
- 默认直连上游；需要时可通过 HTTP CONNECT 代理连接
- 纯标准库 + `grpcio`，不依赖 FastAPI/Flask

## 环境要求

- Python 3.8+
- `grpcio`

```bash
pip install grpcio
```

## 运行

```bash
python3 openai_proxy.py
```

默认监听 `0.0.0.0:8000`，直连 `ksllm-aiplat.changyan.com:8099`。

如果所在网络无法直连 8099，可显式开启代理：

```bash
GPT_USE_PROXY=1 python3 openai_proxy.py
```

会读取 `HTTPS_PROXY` / `HTTP_PROXY`，通过 HTTP CONNECT 隧道访问 gRPC。

也可以让程序自动判断：

```bash
GPT_USE_PROXY=auto python3 openai_proxy.py
```

## 模型映射

| `model` | 上游路由 |
| --- | --- |
| `deepseek` / `deepseek-chat` / `deepseek-reasoner` / `deepseek-v3` | 默认无 prompt label 的 `gpt_session` |
| `chatgpt` / `gpt` / `gpt-3.5-turbo` / `gpt-4` / `gpt-4o` / `gpt-4o-mini` / `openai` | `ETS60_COM_COMPOSITION_COMMENT` |

未识别的 `model` 会回退到 `deepseek`。

## 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `GPT_APP_ID` | `ksyyyxx-etszx` | 鉴权 appId |
| `GPT_APP_KEY` | `KN1d8PVpUI78NJ60` | 鉴权 appKey |
| `GPT_UID` | `openai-proxy` | 鉴权 uid |
| `GPT_DF` | `ets_android` | 设备标识 |
| `GPT_VERSION` | `5.0.0` | 版本号 |
| `GPT_AUTH_URL` | `http://ets.eduaiplat.com/auth/v3/token` | 鉴权地址 |
| `GPT_TARGET_HOST` | `ksllm-aiplat.changyan.com` | gRPC 上游主机 |
| `GPT_TARGET_PORT` | `8099` | gRPC 上游端口 |
| `DEEPSEEK_LABEL` | 空 | DeepSeek 路由使用的 prompt label |
| `CHATGPT_LABEL` | `ETS60_COM_COMPOSITION_COMMENT` | ChatGPT 路由使用的 prompt label |
| `GPT_LISTEN_HOST` | `0.0.0.0` | HTTP 监听地址 |
| `GPT_LISTEN_PORT` | `8000` | HTTP 监听端口 |
| `GPT_TIMEOUT` | `120` | 单次上游请求超时（秒） |
| `GPT_DISABLE_CONTEXT` | `0` | 设为 `1` 时向上游发送 `disableContext` |
| `GPT_USE_PROXY` | `0` | `0` 直连，`1` 走代理，`auto` 跟随代理环境变量 |

## 调用示例

### 列出模型

```bash
curl http://127.0.0.1:8000/v1/models
```

### 非流式

```bash
curl -X POST http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "deepseek",
    "messages": [
      {"role": "user", "content": "只回答两个字：在线"}
    ]
  }'
```

### 流式

```bash
curl -N -X POST http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "deepseek",
    "stream": true,
    "messages": [
      {"role": "user", "content": "从 1 数到 3，只输出数字"}
    ]
  }'
```

### OpenAI SDK

```python
from openai import OpenAI

client = OpenAI(base_url="http://127.0.0.1:8000/v1", api_key="anything")

resp = client.chat.completions.create(
    model="deepseek",  # 或 "chatgpt"
    messages=[
        {"role": "user", "content": "我叫小明"},
        {"role": "assistant", "content": "好的，小明"},
        {"role": "user", "content": "我叫什么？"},
    ],
)
print(resp.choices[0].message.content)
```

## 上下文说明

- 最后一条 `user` 消息作为当前问题
- 之前的 `user` / `assistant` 消息会转成上游的 `dialogHis`
- `system` 消息会拼接到当前问题前面
- 每个请求默认生成新的 `businessId`，避免服务端重复保留上下文
- 也可以通过请求头 `X-Conversation-Id` 或请求体 `user` 指定 `businessId`

## 注意事项

- `chatgpt` 映射的 `ETS60_COM_COMPOSITION_COMMENT` 本质是作文点评模板，不是通用 ChatGPT 入口。遇到非作文任务可能拒答，也可能在回复里暴露 `{{.stem}}` / `{{.studentWork}}` 模板变量。
- `temperature`、`max_tokens`、`top_p` 等参数上游不支持，会被忽略。
- `usage` 中的 token 数是按字符数估算的，不是真实计费值。
- 脚本内置了 APK 中的 `appId` / `appKey`，私有仓库可直接使用；如需更换，通过环境变量覆盖。
- 鉴权 token 只在内存中缓存，不会写入磁盘。
- 如果请求一直超时，先确认 8099 是否可直连；不能直连时设置 `GPT_USE_PROXY=1` 并配置代理。

## 免责声明

本项目仅用于学习和技术研究，请遵守上游服务的使用条款，不要用于商业用途或大规模滥用。
