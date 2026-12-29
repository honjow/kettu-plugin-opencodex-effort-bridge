// @ts-check
/// <reference types="@kettuai/plugin-api" />

// OpenCodex 思考深度桥接：
// 在本机开一个 loopback HTTP 监听器（network.listen），把模型列表里的
// reasoning_efforts / capabilities.reasoning_effort 翻译成 Kettu 识别的
// reasoning + reasoning_levels，其余请求（含 SSE 流式对话）原样透传给 OpenCodex。
// 通过 providers.register 注入一个独立模型供应商，随插件启用而启用、关闭而移除。
// 沙盒约束：仅 kettu 与标准 JS，无 Node/DOM/import/URL/TextEncoder；监听器必须在顶层注册。

const LISTENER_NAME = 'opencodex-effort-bridge'
const PROVIDER_LOCAL_ID = 'opencodex'
const DEFAULT_PROVIDER_NAME = 'OpenCodex 桥'
const MAX_PROVIDER_NAME_CHARS = 32
const PREFERRED_PORT = 10101
// DSH deepseek 适配器支持 off/minimal/low/medium/high/xhigh/max（none 由 Kettu 映射为 off）；
// ultra 不在其中，混进去会被过滤，这里只下发稳定支持的标准档位。
const ALLOWED_LEVELS = ['none', 'low', 'medium', 'high', 'xhigh', 'max']
const MAX_MODEL_LIST_CHARS = 8 * 1024 * 1024
const HEADERS_TIMEOUT_MS = 30000
const STREAM_HEADERS_TIMEOUT_MS = 300000
// network.open 的内联 body 上限约 1MB；内联文本超过约 700K 字符时也走 network.start 分块写入，杜绝 1MB 边界报错。
const INLINE_OPEN_MAX_CHARS = 700 * 1024
// network.write 单次限制 512KB 字节。UTF-8 下中文最坏 3 字节/UTF-16 码元，150K 码元最多约 450KB，安全不超限。
const TEXT_PART_CHARS = 150 * 1024
// Kettu 对本地供应商的健康检查超时仅 5 秒，且超时一律误标为「未运行」(errorKind: not_running)。
// OpenCodex 冷缓存拉取模型目录常需 5 秒以上，因此 /models 必须走内存缓存秒回 + 后台异步刷新。
const MODELS_CACHE_TTL_MS = 20 * 1000
const MODELS_FAIL_BACKOFF_MS = 60 * 1000

/** 禁止转发给上游的 hop-by-hop / Kettu 自管头。 @type {Record<string, boolean>} */
const DROP_REQUEST_HEADERS = {
  host: true,
  connection: true,
  'content-length': true,
  'transfer-encoding': true,
  upgrade: true,
  'keep-alive': true,
  'proxy-connection': true,
  'proxy-authorization': true,
  te: true,
  trailer: true,
  expect: true,
  'accept-encoding': true,
}

/** @type {string} 监听器完整 URL（含 32 位随机路径 secret），如 http://127.0.0.1:10101/<hex> */
let listenerUrl = ''
/** @type {string} 本次脚本运行中已成功注册的 baseUrl，避免重复 register 冲掉同步来的 reasoningLevels */
let registeredBaseUrl = ''
/** @type {string} 本次脚本运行中最近应用过的显示名，防止 providers.list 延迟导致重复 update */
let lastAppliedName = ''
/** @type {any} provider_name 输入防抖计时器 */
let nameSyncTimer = null
/** 同步序号：并发触发时只有最新一次生效 */
let syncTicket = 0
/** @type {{ total: number, withEfforts: number } | null} */
let lastModelStats = null
/** @type {string | null} 已注入思考档位的模型列表 JSON 字符串缓存，收到探测立即返回 */
let cachedModelsBody = null
let cachedModelsAt = 0
let modelsFailAt = 0
let modelsCacheGen = 0
/** @type {Promise<string> | null} 进行中的上游模型拉取（单飞去重，预热与请求共享同一次） */
let modelsInflight = null


/**
 * 提取异常文本。
 * @param {unknown} err
 */
function errMessage(err) {
  return err && typeof err === 'object' && 'message' in err ? String(err.message) : String(err)
}

/**
 * 安全设置状态栏文本（status.set 上限 120 字符，截断保护且不阻断主流程）。
 * @param {string} text
 */
async function setStatus(text) {
  const short = text.replace(/\s+/g, ' ').trim().slice(0, 118)
  await kettu.call('status.set', short).catch(() => {})
}

/**
 * 读取用户自定义的供应商显示名：去首尾空白与换行，限长 32 字符，留空回退默认名。
 */
async function getProviderDisplayName() {
  try {
    const raw = await kettu.call('settings.get', 'provider_name')
    const clean = typeof raw === 'string' ? raw.replace(/\s+/g, ' ').trim().slice(0, MAX_PROVIDER_NAME_CHARS) : ''
    return clean || DEFAULT_PROVIDER_NAME
  } catch (_e) {
    return DEFAULT_PROVIDER_NAME
  }
}

/**
 * 规范化上游地址：去掉末尾斜杠，确保以 /v1 结尾。
 * @param {string} raw
 */
function normalizeUpstream(raw) {
  const trimmed = String(raw || '').trim().replace(/\/+$/, '')
  if (!/^https?:\/\/[^\s/]+/i.test(trimmed)) throw new Error('上游地址格式不正确')
  return /\/v1$/i.test(trimmed) ? trimmed : trimmed + '/v1'
}

/** 从监听器 URL 提取 origin（QuickJS 无 URL 类，用正则）。 @param {string} url */
function originOf(url) {
  const m = /^(https?:\/\/[^/?#]+)/i.exec(String(url || ''))
  return m ? m[1].toLowerCase() : ''
}

/**
 * 把监听器收到的 event.path 映射为上游 /v1 下的路径（保留 query）。
 * 兼容 /models、/v1/models、/chat/completions、/v1/chat/completions。
 * @param {string} upstreamBase
 * @param {string} eventPath
 * @param {string} search
 */
function targetUrlFor(upstreamBase, eventPath, search) {
  let p = String(eventPath || '').replace(/^\/+/, '')
  if (/^v1(\/|$)/i.test(p)) p = p.slice(2).replace(/^\/+/, '')
  if (!p) p = 'models'
  return upstreamBase + '/' + p + (search || '')
}

/**
 * 清洗请求头：去 hop-by-hop 与禁用名，强制 identity 编码（SSE 与 JSON 不压缩，直接透传/改写）。
 * @param {Record<string, string>} raw
 */
function cleanHeaders(raw) {
  /** @type {Record<string, string>} */
  const out = {}
  let count = 0
  for (const key of Object.keys(raw || {})) {
    const lower = key.toLowerCase()
    if (DROP_REQUEST_HEADERS[lower]) continue
    if (!/^[A-Za-z0-9-]{1,100}$/.test(lower)) continue
    out[lower] = String(raw[key])
    if (++count >= 48) break
  }
  out['accept-encoding'] = 'identity'
  return out
}

/**
 * 从 OpenCodex 模型条目提取标准思考档位数组。
 * 兼容 Grok 风格 reasoning_efforts: [{value,label}] / ["low",...] 以及 capabilities.reasoning_effort: [...]。
 * @param {Record<string, any>} item
 * @returns {string[]}
 */
function extractEffortLevels(item) {
  const caps = item && item.capabilities && typeof item.capabilities === 'object' ? item.capabilities : null
  const raw =
    (caps && Array.isArray(caps.reasoning_effort) ? caps.reasoning_effort : null) ||
    (Array.isArray(item.reasoning_efforts) ? item.reasoning_efforts : null) ||
    (Array.isArray(item.reasoning_levels) ? item.reasoning_levels : null)
  if (!raw) return []
  /** @type {string[]} */
  const levels = []
  for (const entry of raw) {
    const value = typeof entry === 'string' ? entry : entry && typeof entry.value === 'string' ? entry.value : ''
    const v = value.trim().toLowerCase()
    if (ALLOWED_LEVELS.indexOf(v) >= 0 && levels.indexOf(v) < 0) levels.push(v)
  }
  return levels
}

/**
 * 改写 /models 响应体，注入 reasoning 与 reasoning_levels，并记录统计。
 * @param {string} text
 * @returns {string}
 */
function rewriteModelsPayload(text) {
  let data
  try {
    data = JSON.parse(text)
  } catch (_e) {
    return text
  }
  const list = Array.isArray(data) ? data : data && Array.isArray(data.data) ? data.data : data && Array.isArray(data.models) ? data.models : null
  if (!list) return text
  let withEfforts = 0
  let total = 0
  for (const item of list) {
    if (!item || typeof item !== 'object') continue
    total++
    const levels = extractEffortLevels(item)
    if (levels.length > 0) {
      item.reasoning = true
      item.reasoning_levels = levels
      withEfforts++
    } else if (item.reasoning !== true) {
      const caps = item.capabilities && typeof item.capabilities === 'object' ? item.capabilities : {}
      if (item.supports_reasoning === true || item.supports_reasoning_effort === true || caps.supports_reasoning === true) {
        item.reasoning = true
      }
    }
  }
  lastModelStats = { total: total, withEfforts: withEfforts }
  return JSON.stringify(data)
}

/**
 * 把上游模型列表转成 providers.register 可用的初始 models（白名单字段，避免 modelsOf 报错）。
 * @param {string} text
 * @returns {import('@kettuai/plugin-api').ProviderModelInput[]}
 */
function initialProviderModels(text) {
  const models = []
  try {
    const data = JSON.parse(text)
    const list = Array.isArray(data) ? data : data && Array.isArray(data.data) ? data.data : []
    for (const item of list) {
      if (!item || typeof item.id !== 'string' || !item.id) continue
      /** @type {import('@kettuai/plugin-api').ProviderModelInput} */
      const entry = { id: item.id }
      if (typeof item.name === 'string' && item.name && item.name.length <= 128) entry.name = item.name
      const ctx = Number(item.context_window || (item.capabilities && item.capabilities.context_window) || item.contextWindow)
      if (Number.isInteger(ctx) && ctx >= 1000 && ctx <= 100000000) entry.contextWindow = ctx
      const maxOut = Number(item.max_output_tokens || (item.capabilities && item.capabilities.max_output_tokens) || item.maxOutputTokens)
      if (Number.isInteger(maxOut) && maxOut >= 1 && maxOut <= 100000000) entry.maxOutputTokens = maxOut
      if (extractEffortLevels(item).length > 0) entry.reasoning = true
      models.push(entry)
    }
  } catch (_e) {}
  return models
}

/**
 * 读取 network.open 的 handle 全部文本（保证未压缩、UTF-8 边界完整），并负责关闭 handle。
 * @param {string} handle
 */
async function readAllHandleText(handle) {
  const parts = []
  let size = 0
  try {
    for (;;) {
      const part = await kettu.call('network.read', handle)
      if (part && part.data) {
        size += part.data.length
        if (size > MAX_MODEL_LIST_CHARS) throw new Error('模型列表响应过大')
        parts.push(part.data)
      }
      if (!part || part.done) break
    }
  } finally {
    await kettu.call('network.close', handle).catch(() => {})
  }
  return parts.join('')
}

/** 构造 JSON 响应给监听器调用方。 @param {number} status @param {any} payload */
function jsonAnswer(status, payload) {
  return { status: status, headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload) }
}

/**
 * 把内联字符串按 UTF-16 安全边界分片写入流式请求（不拆散代理对 emoji）。
 * @param {string} targetHandle
 * @param {string} text
 */
async function writeTextParts(targetHandle, text) {
  let offset = 0
  while (offset < text.length) {
    let end = Math.min(text.length, offset + TEXT_PART_CHARS)
    if (end < text.length) {
      const code = text.charCodeAt(end - 1)
      if (code >= 0xd800 && code <= 0xdbff) end--
    }
    await kettu.call('network.write', targetHandle, text.slice(offset, end), { encoding: 'text' })
    offset = end
  }
}

/**
 * 把监听器传入的 bodyHandle 循环读取并原样泵入上游请求。
 * 注意：bodyHandle 只能用 network.read 读，绝不能直接作为 network.open 的 { handle } 传入
 * （network.open 的 { handle } 只认 network.download 下载文件句柄，否则报 file handle is unknown）。
 * 用 base64 模式读一块写一块，各块独立编解码，天然避开跨块字节对齐与 UTF-8 截断问题。
 * @param {string} sourceHandle
 * @param {string} targetHandle
 */
async function pumpBodyHandle(sourceHandle, targetHandle) {
  for (;;) {
    const part = await kettu.call('network.read', sourceHandle, { encoding: 'base64' })
    if (part && part.data) {
      await kettu.call('network.write', targetHandle, part.data, { encoding: 'base64' })
    }
    if (!part || part.done) break
  }
}

/**
 * 转发带请求体的上游请求并返回 OpenedResponse（其 handle 交给 Kettu 宿主直接管道回客户端，不占用脚本内存）。
 * @param {string} url
 * @param {string} method
 * @param {Record<string, string>} headers
 * @param {import('@kettuai/plugin-api').ListenerRequest} event
 * @returns {Promise<import('@kettuai/plugin-api').OpenedResponse>}
 */
async function openUpstreamWithBody(url, method, headers, event) {
  const inlineText = typeof event.body === 'string' && event.body.length > 0 ? event.body : null
  const inlineBase64 = !inlineText && event.encoding === 'base64' && typeof event.body === 'string' ? event.body : null

  if (!event.bodyHandle && (inlineText === null || inlineText.length <= INLINE_OPEN_MAX_CHARS)) {
    /** @type {import('@kettuai/plugin-api').RequestBody | undefined} */
    let body
    if (inlineText !== null) body = inlineText
    else if (inlineBase64 !== null) body = { base64: inlineBase64 }
    return kettu.call('network.open', url, {
      method: method,
      headers: headers,
      ...(body !== undefined ? { body: body } : {}),
      timeoutMs: STREAM_HEADERS_TIMEOUT_MS,
    })
  }

  // 大 body（监听器 bodyHandle）或超长内联 body：network.start + network.write + network.finish 流式发送
  const started = await kettu.call('network.start', url, { method: method, headers: headers })
  const reqHandle = started.handle
  try {
    if (event.bodyHandle) {
      await pumpBodyHandle(event.bodyHandle, reqHandle)
    } else if (inlineText !== null) {
      await writeTextParts(reqHandle, inlineText)
    }
    const res = await kettu.call('network.finish', reqHandle, { timeoutMs: STREAM_HEADERS_TIMEOUT_MS })
    if (!res) throw new Error('上游流式请求结束但未返回响应')
    return res
  } catch (err) {
    await kettu.call('network.close', reqHandle).catch(() => {})
    if (event.bodyHandle) await kettu.call('network.close', event.bodyHandle).catch(() => {})
    throw err
  }
}

/**
 * 拉取上游模型列表文本。
 * @param {string} upstreamBase
 */
async function fetchUpstreamModelsText(upstreamBase) {
  const res = await kettu.call('network.open', upstreamBase + '/models', {
    method: 'GET',
    headers: { 'accept-encoding': 'identity' },
    timeoutMs: HEADERS_TIMEOUT_MS,
  })
  const text = await readAllHandleText(res.handle)
  if (res.status < 200 || res.status >= 300) {
    throw Object.assign(new Error('上游 /models 返回 HTTP ' + res.status + (text ? ': ' + text.slice(0, 200) : '')), { status: res.status })
  }
  return text
}

/** 从上游拉取模型并写入缓存（带代数检查，防止改上游地址后旧请求覆盖新缓存）。 */
async function pullAndCacheModels() {
  const gen = modelsCacheGen
  const upstreamRaw = await kettu.call('settings.get', 'upstream_url')
  const upstreamBase = normalizeUpstream(typeof upstreamRaw === 'string' ? upstreamRaw : '')
  const text = await fetchUpstreamModelsText(upstreamBase)
  const body = rewriteModelsPayload(text)
  if (gen === modelsCacheGen) {
    cachedModelsBody = body
    cachedModelsAt = Date.now()
    modelsFailAt = 0
  }
  return body
}

/** 单飞拉取最新模型（并发调用共享同一个 Promise）。 */
function ensureModelsBody() {
  if (!modelsInflight) {
    modelsInflight = pullAndCacheModels().finally(() => {
      modelsInflight = null
    })
  }
  return modelsInflight
}

/** 后台异步刷新缓存：不阻塞当前 HTTP 响应，失败保留旧缓存并按 60 秒退避。 */
function refreshModelsInBackground() {
  if (modelsInflight) return
  if (modelsFailAt && Date.now() - modelsFailAt < MODELS_FAIL_BACKOFF_MS) return
  void ensureModelsBody().catch((err) => {
    modelsFailAt = Date.now()
    console.warn('models background refresh failed:', errMessage(err))
  })
}

/** 处理监听器收到的请求。 @param {import('@kettuai/plugin-api').ListenerRequest} event */
async function onListenerRequest(event) {
  let cleanPath = String(event.path || '').replace(/^\/+/, '')
  if (/^v1(\/|$)/i.test(cleanPath)) cleanPath = cleanPath.slice(2).replace(/^\/+/, '')
  if (event.method === 'GET' && cleanPath === 'healthz') {
    return jsonAnswer(200, { ok: true, provider: PROVIDER_LOCAL_ID, models: lastModelStats })
  }

  const upstreamRaw = await kettu.call('settings.get', 'upstream_url')
  const upstreamBase = normalizeUpstream(typeof upstreamRaw === 'string' ? upstreamRaw : '')
  const url = targetUrlFor(upstreamBase, event.path, event.search || '')
  const headers = cleanHeaders(event.headers || {})

  if (event.method === 'GET' && cleanPath === 'models') {
    // 有缓存：立即毫秒级返回，过期则后台异步拉新（stale-while-revalidate），保证 Kettu 探测永不触发 5 秒超时。
    if (cachedModelsBody !== null) {
      if (Date.now() - cachedModelsAt >= MODELS_CACHE_TTL_MS) refreshModelsInBackground()
      return { status: 200, headers: { 'content-type': 'application/json' }, body: cachedModelsBody }
    }
    // 首次启动缓存尚未就绪：透传拉取结果，失败按上游状态码如实返回（不返回假空列表以免清空模型）。
    try {
      const body = await ensureModelsBody()
      return { status: 200, headers: { 'content-type': 'application/json' }, body: body }
    } catch (err) {
      const status = err && typeof err === 'object' && 'status' in err && typeof err.status === 'number' ? err.status : 502
      return jsonAnswer(status, { error: { message: '上游模型列表暂不可用：' + errMessage(err), type: 'bad_gateway' } })
    }
  }

  if (event.method !== 'GET' && event.method !== 'HEAD') {
    const res = await openUpstreamWithBody(url, event.method, headers, event)
    const ctype = res.headers['content-type'] || 'application/json'
    return { status: res.status, headers: { 'content-type': ctype }, body: { handle: res.handle } }
  }

  const res = await kettu.call('network.open', url, {
    method: event.method,
    headers: headers,
    timeoutMs: STREAM_HEADERS_TIMEOUT_MS,
  })
  // 流式正文交给 Kettu 宿主直接管道传输（不经脚本内存，无 2 秒脚本时限限制）
  const ctype = res.headers['content-type'] || 'application/json'
  return { status: res.status, headers: { 'content-type': ctype }, body: { handle: res.handle } }
}

/** 简短状态栏提示：用户未保存 url 设置项时给出可操作的指引。 */
async function syncProvider() {
  const ticket = ++syncTicket
  try {
    if (!listenerUrl) throw new Error('监听器尚未就绪')
    const upstreamSetting = await kettu.call('settings.get', 'upstream_url')
    const upstreamBase = normalizeUpstream(String(upstreamSetting || ''))

    // 1. 先确认能连上游（若 upstream_url 尚未被用户保存，network.custom 会在这里拒绝 http 私网地址）
    let modelsBody = ''
    try {
      if (cachedModelsBody !== null && Date.now() - cachedModelsAt < MODELS_CACHE_TTL_MS) {
        modelsBody = cachedModelsBody
      } else {
        modelsBody = await ensureModelsBody()
      }
    } catch (err) {
      if (ticket !== syncTicket) return
      await setStatus('待授权上游：请在插件设置里把「OpenCodex 上游地址」点保存一次（或末尾加 / 再删掉）')
      console.warn('upstream not reachable yet:', errMessage(err))
      return
    }
    if (ticket !== syncTicket) return

    // 2. 已用相同 baseUrl 注册过则不重复 register（含 reload/重启后通过 providers.list 查到的既有供应商），
    //    防止 modelsOf 重建模型对象而覆盖 Kettu 已同步的 reasoningLevels。
    const desiredBaseUrl = listenerUrl.replace(/\/+$/, '') + '/v1'
    const desiredName = await getProviderDisplayName()
    if (ticket !== syncTicket) return
    /** @type {any} */
    let matched = null
    let alreadyRegistered = registeredBaseUrl === desiredBaseUrl
    if (!alreadyRegistered || lastAppliedName !== desiredName) {
      try {
        const existing = await kettu.call('providers.list')
        matched = existing.find((p) => {
          const chatUrl = p && p.endpoints ? p.endpoints.chat : ''
          return typeof chatUrl === 'string' && chatUrl.replace(/\/+$/, '') === desiredBaseUrl && p.models && p.models.length > 0
        }) || null
        if (matched) alreadyRegistered = true
      } catch (err) {
        console.warn('providers.list check failed:', errMessage(err))
      }
    }
    if (alreadyRegistered) {
      registeredBaseUrl = desiredBaseUrl
      const currentName = matched && matched.name ? String(matched.name) : lastAppliedName || desiredName
      if (currentName !== desiredName && lastAppliedName !== desiredName) {
        try {
          await kettu.call('providers.update', { id: PROVIDER_LOCAL_ID, name: desiredName })
          lastAppliedName = desiredName
          await setStatus(`已改名为「${desiredName}」（可在供应商页点一次「同步模型」刷新精确档位）`)
          return
        } catch (err) {
          console.warn('providers.update rename failed, falling back to register:', errMessage(err))
          // 落入下方 register 分支以新名称注册
        }
      } else {
        if (!lastAppliedName) lastAppliedName = currentName
        const s = lastModelStats
        await setStatus(s ? `运行中：${s.total} 个模型（${s.withEfforts} 个带思考档位）` : '运行中')
        return
      }
    }

    const initialModels = initialProviderModels(modelsBody)
    if (initialModels.length === 0) {
      await setStatus('上游模型列表为空，请检查 OpenCodex 是否在运行')
      return
    }
    try {
      await kettu.call('providers.register', {
        id: PROVIDER_LOCAL_ID,
        name: desiredName,
        protocol: 'chat',
        baseUrl: desiredBaseUrl,
        models: initialModels,
      })
    } catch (err) {
      const msg = errMessage(err)
      if (/baseUrl|origin|https/i.test(msg)) {
        await setStatus(`待授权桥接地址：请在插件设置里保存一次桥接地址（origin 需为 ${originOf(listenerUrl)}）`)
      } else {
        await setStatus('注册供应商失败：' + msg.slice(0, 120))
      }
      console.warn('providers.register failed:', msg)
      return
    }
    registeredBaseUrl = desiredBaseUrl
    lastAppliedName = desiredName
    const s = lastModelStats
    await setStatus(s ? `运行中：已注入模型供应商（${s.total} 个模型，${s.withEfforts} 个精确档位；可点一次「同步模型」立即刷新档位）` : '运行中：已注入模型供应商')
  } catch (err) {
    const msg = errMessage(err)
    console.warn('syncProvider error:', msg)
    await setStatus('桥接异常：' + msg.slice(0, 120))
  }
}

/** 启动监听器（固定 10101，被占时回退系统分配空闲端口）。 */
async function startListener() {
  try {
    const l = await kettu.call('network.listen', { name: LISTENER_NAME, port: PREFERRED_PORT })
    listenerUrl = l.url
  } catch (_e) {
    const l = await kettu.call('network.listen', { name: LISTENER_NAME })
    listenerUrl = l.url
  }
  // 监听器一打开就立刻后台预热模型缓存，不等外部探测触发。
  void ensureModelsBody().catch(() => {})
  await syncProvider()
}

// 顶层注册所有事件监听器（Kettu 要求同步注册，不在回调注册前跑慢操作）
kettu.on('network.request', async (event) => {
  try {
    return await onListenerRequest(event)
  } catch (err) {
    const msg = errMessage(err)
    return jsonAnswer(502, { error: { message: 'OpenCodex 桥接转发失败：' + msg, type: 'bad_gateway' } })
  }
})

kettu.on('settings.changed', async (event) => {
  if (event.key === 'provider_name') {
    // 输入框连续编辑时防抖，避免每个字符都重建一次供应商模型表
    if (nameSyncTimer !== null) clearTimeout(nameSyncTimer)
    nameSyncTimer = setTimeout(() => {
      nameSyncTimer = null
      void syncProvider()
    }, 600)
    return
  }
  if (event.key !== 'listen_origin' && event.key !== 'upstream_url') return
  if (event.key === 'upstream_url') {
    // 上游地址变化时作废旧缓存与退避，立即拉取新上游
    modelsCacheGen++
    cachedModelsBody = null
    cachedModelsAt = 0
    modelsFailAt = 0
  }
  await syncProvider()
})

void startListener().catch(async (err) => {
  const msg = errMessage(err)
  console.error('bridge listener failed:', msg)
  await setStatus('桥接启动失败：' + msg.slice(0, 120)).catch(() => {})
})
