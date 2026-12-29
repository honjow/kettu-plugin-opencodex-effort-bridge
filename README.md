# OpenCodex 思考深度桥接（Kettu 插件）

让 Kettu 的 DSH 等智能体在使用 OpenCodex 时正确显示并使用思考深度档位，并且**随插件开关即启停**。

## 原理

1. **本地中转**：通过官方 `network.listen` 在本机 `127.0.0.1:10101`（带 32 位随机路径密钥）开启监听器，纯沙盒 JavaScript 实现，不需要 Python、launchd 或常驻外部进程。
2. **模型档位翻译**：OpenCodex 的 `/v1/models` 默认把思考档位放在 `reasoning_efforts` / `capabilities.reasoning_effort`（Grok 风格），而 Kettu 只认 `reasoning`（布尔）和 `reasoning_levels`（字符串数组）。插件拦截 `GET /models` 并自动补齐这两个字段（过滤掉 DSH 不支持的 `ultra` 等档位），其余字段不动。
3. **流式透传**：聊天等其他请求（如 `/v1/chat/completions`）的请求体和响应流通过 Kettu 宿主句柄（`{ handle }`）直接管道传输，不经过脚本内存，支持任意长度的 SSE 流。
4. **原生模型供应商**：通过 `providers.register` 注入独立供应商「OpenCodex 桥」，不修改你原有的 OpenCodex 供应商配置，也不写 `providers.json`。Kettu 会自动从桥接器同步精确的 `reasoningLevels`（默认每 5 分钟轮询，也可在供应商页手动点一次「同步模型」立即生效）。

## 首次安装后的一次性授权（10 秒）

Kettu 安全策略规定：`http://127.0.0.1` 这类本机 HTTP 地址，只有用户**亲手保存过** `url` 类型设置项后才会放行（`network.custom` / `customOrigins`）。因此安装后需要在插件设置里保存两个已预填好的地址：

1. 打开 **Marketplace → 已安装 → OpenCodex 思考深度桥接 → 设置**。
2. 对下面两项分别点一下保存（或在地址末尾加一个 `/`、再点一下别处触发保存）：
   - **桥接地址（origin）**：默认 `http://127.0.0.1:10101`
   - **OpenCodex 上游地址**：默认 `http://127.0.0.1:10100/v1`
3. 保存后插件自动注册「OpenCodex 桥」模型供应商。状态栏出现「运行中：已注入模型供应商…」即成功。
4. 若模型已显示但希望立刻获得每个模型精确的档位（如 `low/medium/high/xhigh/max`），在 **设置 → 模型供应商 → OpenCodex 桥** 里点一次「同步模型」即可（之后自动同步，新模型上架也会自动获得正确档位）。
5. 想换别的供应商名字：在插件设置的 **「供应商显示名称」** 里填写即可（默认 `OpenCodex 桥`，留空恢复默认，最长 32 字符）。改名通过 `providers.update` 完成；改名后如档位短暂回到通用档位，到供应商页点一次「同步模型」或等后台 5 分钟轮询自动补齐。
6. **模型列表缓存防误判「未运行」**：Kettu 对本地供应商健康检查只给 5 秒超时，超时一律显示「未运行」；而 OpenCodex 冷缓存刷新模型目录常超过 5 秒。插件因此将 `/models` 缓存在内存中：收到请求毫秒级返回缓存（过期则后台异步刷新），后台拉取失败保留旧缓存并按 60 秒退避。改上游地址或重载插件后会自动重新预热，无需手动维护缓存。
7. **大请求体流式转发（防超长上下文 502）**：Kettu 监听器对超过约 1 MB 的请求体不再内联为字符串，而是下发 `bodyHandle`（流式句柄）。该句柄只能用 `network.read` 读取，绝不可直接传给 `network.open` 的 `body: { handle }`（后者只认 `network.download` 文件句柄，否则报 `file handle is unknown` 502）。插件通过 `network.start` + `network.write` + `network.finish` 以 base64 分块原样泵送，支持任意大小的长上下文请求。

> 以后 OpenCodex 更新了模型、重启了 Kettu 或升级了 Kettu 版本，都**不需要**重新做任何事。

## 日常使用与开关

- **开启插件**：桥接监听器运行，桥接供应商出现在「模型供应商」列表中，在 DSH 会话里选择 `OpenCodex 桥` 下的模型即可使用思考深度。
- **关闭插件**：Kettu 自动关闭监听器，并自动移除桥接模型供应商；你原来的 OpenCodex 供应商和历史会话完全不受影响。再次打开插件时供应商自动恢复。
- **卸载插件**：桥接器及其注册的模型供应商一并移除，无任何残留文件或后台守护进程。

## 开发与测试

```bash
npm run check   # TypeScript strict 类型检查（需要本机存在 node_modules/.bin/tsc）
npm test        # node --test 运行官方 @kettuai/plugin-api/testing 沙盒测试
```

权限说明：仅声明 `network.listen`、`network.custom`、`providers.register`、`background`（`status.set` 无需权限）。不申请 `network:*`、文件写入、shell 子进程等权限。
