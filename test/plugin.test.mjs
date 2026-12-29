import assert from 'node:assert/strict'
import path from 'node:path'
import test from 'node:test'
import { loadPlugin } from '@kettuai/plugin-api/testing'

const root = path.resolve(import.meta.dirname, '..')
const LISTENER_NAME = 'opencodex-effort-bridge'
const INLINE_THRESHOLD_FOR_TEST = 700 * 1024

/** 构造贴近 OpenCodex 真实 /v1/models 的响应数据（Grok 风格 reasoning_efforts + capabilities）。 */
function sampleUpstreamModels() {
  return {
    object: 'list',
    data: [
      {
        id: 'gpt-6.2-sol',
        owned_by: 'openai',
        context_window: 400000,
        max_output_tokens: 64000,
        supports_reasoning_effort: true,
        reasoning_efforts: [
          { value: 'low', label: 'Low' },
          { value: 'medium', label: 'Medium' },
          { value: 'high', label: 'High' },
          { value: 'xhigh', label: 'XHigh' },
          { value: 'max', label: 'Max' },
          { value: 'ultra', label: 'Ultra' },
        ],
      },
      {
        id: 'combo/deepseek-flash',
        supports_reasoning_effort: true,
        reasoning_efforts: ['low', 'high', 'max'],
      },
      {
        id: 'cap-only/model',
        capabilities: { supports_reasoning: true, reasoning_effort: ['low', 'medium', 'high'] },
      },
      {
        id: 'buddy2api/plain-model',
        object: 'model',
      },
    ],
  }
}

async function waitFor(cond, label = 'condition') {
  for (let i = 0; i < 100; i++) {
    if (cond()) return
    await new Promise((resolve) => setImmediate(resolve))
  }
  throw new Error('Timed out waiting for ' + label)
}

test('requires saved loopback url settings before registering, then auto-injects provider', async () => {
  let upstreamReachable = false
  const payload = sampleUpstreamModels()
  const plugin = loadPlugin(root, {
    fetch: (req) => {
      assert.equal(req.url, 'http://127.0.0.1:10100/v1/models')
      if (!upstreamReachable) throw new Error('address is on this computer; requires saved url setting with network.custom')
      return { status: 200, headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload) }
    },
  })

  // 未保存 url 设置项（network.custom 拦截）时：不注册残缺供应商，状态栏提示授权上游
  await waitFor(() => plugin.statuses.length > 0, 'initial status')
  assert.equal(plugin.providers.size, 0)
  assert.match(String(plugin.statuses.at(-1)), /上游地址/)

  // 用户保存上游地址 → 触发 settings.changed 后自动拉通并尝试注册
  upstreamReachable = true
  // 模拟用户在设置里给地址末尾加 "/" 保存（触发 settings.changed，脚本会规范化去掉尾斜杠）
  plugin.setSetting('upstream_url', 'http://127.0.0.1:10100/v1/')
  await plugin.emit('settings.changed', { key: 'upstream_url', secret: false, value: 'http://127.0.0.1:10100/v1/' })
  await waitFor(() => plugin.providers.size === 1, 'provider registration')
  assert.ok(plugin.statuses.some((s) => String(s).includes('精确档位')))

  const provider = [...plugin.providers.values()][0]
  assert.equal(provider.protocol, 'chat')
  assert.match(provider.baseUrl, /^http:\/\/127\.0\.0\.1:10101\/[a-z]{32}\/v1$/)
  assert.equal(provider.models.length, 4)
  const named = Object.fromEntries(provider.models.map((m) => [m.id, m]))
  assert.equal(named['gpt-6.2-sol'].reasoning, true)
  assert.equal(named['buddy2api/plain-model'].reasoning, undefined)
})

test('serves /models with exact reasoning_levels and translates OpenCodex fields', async () => {
  const payload = sampleUpstreamModels()
  const plugin = loadPlugin(root, {
    fetch: () => ({ status: 200, headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload) }),
  })
  await waitFor(() => plugin.listening.has(LISTENER_NAME) && plugin.providers.size === 1, 'listener and provider')

  // 支持带 /v1 与不带 /v1 两种路径
  for (const path of ['/v1/models', '/models']) {
    const res = await plugin.request(LISTENER_NAME, {
      method: 'GET',
      path,
      headers: { Authorization: 'Bearer 123' },
    })
    assert.equal(res.status, 200)
    const body = JSON.parse(res.body)
    assert.equal(body.data.length, 4)
    const byId = Object.fromEntries(body.data.map((m) => [m.id, m]))
    // ultra 被过滤（DSH 不支持 ultra），保留 low/medium/high/xhigh/max
    assert.deepEqual(byId['gpt-6.2-sol'].reasoning_levels, ['low', 'medium', 'high', 'xhigh', 'max'])
    assert.equal(byId['gpt-6.2-sol'].reasoning, true)
    assert.deepEqual(byId['combo/deepseek-flash'].reasoning_levels, ['low', 'high', 'max'])
    assert.deepEqual(byId['cap-only/model'].reasoning_levels, ['low', 'medium', 'high'])
    // 未上报档位的模型不硬塞档位
    assert.equal(byId['buddy2api/plain-model'].reasoning_levels, undefined)
  }
})

test('forwards chat completions body, auth header and streams SSE response via handle', async () => {
  const sseChunks = ['data: {"choices":[{"delta":{"content":"你"}}]}\n\n', 'data: {"choices":[{"delta":{"content":"好"}}]}\n\n', 'data: [DONE]\n\n']
  /** @type {any[]} */
  const captured = []
  const plugin = loadPlugin(root, {
    fetch: (req) => {
      if (req.url.endsWith('/models')) {
        return { status: 200, body: JSON.stringify(sampleUpstreamModels()) }
      }
      captured.push(req)
      return { status: 200, headers: { 'content-type': 'text/event-stream' }, parts: sseChunks }
    },
  })
  await waitFor(() => plugin.providers.size === 1, 'provider registration')

  const res = await plugin.request(LISTENER_NAME, {
    method: 'POST',
    path: '/v1/chat/completions',
    headers: { Authorization: 'Bearer secret-token', 'Content-Type': 'application/json', Connection: 'keep-alive' },
    body: JSON.stringify({ model: 'gpt-6.2-sol', reasoning_effort: 'high', stream: true, messages: [{ role: 'user', content: '你好' }] }),
  })
  assert.equal(res.status, 200)
  assert.equal(captured.length, 1)
  const sent = captured[0]
  assert.equal(sent.url, 'http://127.0.0.1:10100/v1/chat/completions')
  assert.equal(sent.method, 'POST')
  assert.equal(sent.headers.authorization, 'Bearer secret-token')
  assert.equal(sent.headers.connection, undefined)
  assert.equal(sent.headers['accept-encoding'], 'identity')
  const sentBody = typeof sent.body === 'string' ? JSON.parse(sent.body) : JSON.parse(String(sent.raw ?? sent.body))
  assert.equal(sentBody.reasoning_effort, 'high')
  assert.ok(String(res.body).includes('data: [DONE]'))
  assert.ok(String(res.body).includes('"你"') && String(res.body).includes('"好"'))
})

test('streams oversized inline request body via network.start without corruption or 1MB limit failure', async () => {
  /** @type {any[]} */
  const captured = []
  const plugin = loadPlugin(root, {
    fetch: (req) => {
      if (req.url.endsWith('/models')) {
        return { status: 200, body: JSON.stringify(sampleUpstreamModels()) }
      }
      captured.push(req)
      return { status: 200, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ ok: true }) }
    },
  })
  await waitFor(() => plugin.providers.size === 1, 'provider registration')

  // 超过 1MB 且含多字节中文与代理对 emoji，覆盖 TEXT_PART_CHARS 边界切分不拆字符
  const bigContent = ('长上下文数据段_' + '中文'.repeat(80) + '🚀🧠').repeat(6000)
  const payload = JSON.stringify({ model: 'gpt-6.2-sol', stream: true, messages: [{ role: 'user', content: bigContent }] })
  assert.ok(payload.length > INLINE_THRESHOLD_FOR_TEST, 'payload must exceed inline open threshold')

  const res = await plugin.request(LISTENER_NAME, {
    method: 'POST',
    path: '/v1/chat/completions',
    headers: { Authorization: 'Bearer secret-token', 'Content-Type': 'application/json' },
    body: payload,
  })
  assert.equal(res.status, 200)
  assert.equal(captured.length, 1)
  const receivedRaw = typeof captured[0].body === 'string' ? captured[0].body : String(captured[0].raw)
  assert.equal(receivedRaw.length, payload.length)
  assert.equal(JSON.parse(receivedRaw).messages[0].content, bigContent)
})

test('does not re-register provider on redundant settings change (preserves synced reasoningLevels)', async () => {
  const plugin = loadPlugin(root, {
    fetch: () => ({ status: 200, body: JSON.stringify(sampleUpstreamModels()) }),
  })
  await waitFor(() => plugin.providers.size === 1, 'provider registration')
  const id = [...plugin.providers.keys()][0]
  // 模拟 Kettu 自动模型刷新后写入的精确 reasoningLevels
  const stored = plugin.providers.get(id)
  stored.models[0].reasoningLevels = ['low', 'medium', 'high']
  plugin.providers.set(id, stored)

  plugin.setSetting('upstream_url', 'http://127.0.0.1:10100/v1/')
  await plugin.emit('settings.changed', { key: 'upstream_url', secret: false, value: 'http://127.0.0.1:10100/v1/' })
  assert.equal(plugin.providers.get(id), stored, 'provider entry must not be rebuilt by redundant register')
  assert.deepEqual(plugin.providers.get(id).models[0].reasoningLevels, ['low', 'medium', 'high'])
})

test('serves cached /models instantly under upstream stalls and without cache passes through upstream 503', async () => {
  let modelsCalls = 0
  let failModels = false
  const plugin = loadPlugin(root, {
    fetch: (req) => {
      if (req.url.endsWith('/models')) {
        modelsCalls++
        if (failModels) return { status: 503, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ error: { message: 'upstream down' } }) }
        return { status: 200, body: JSON.stringify(sampleUpstreamModels()) }
      }
      return { status: 503, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ error: { message: 'upstream down' } }) }
    },
  })
  await waitFor(() => plugin.providers.size === 1, 'provider registration')
  const callsAfterStart = modelsCalls

  const health = await plugin.request(LISTENER_NAME, { method: 'GET', path: '/healthz' })
  assert.equal(health.status, 200)
  assert.equal(JSON.parse(health.body).ok, true)

  // 根因回归测试：上游冷缓存刷新超 5 秒时，桥接器用内存缓存毫秒返回，避免 Kettu 探测误标「未运行」(not_running)。
  // 上游挂掉时已有缓存同样返回 200 与缓存模型，绝不返回空列表清空模型。
  failModels = true
  for (let i = 0; i < 5; i++) {
    const cached = await plugin.request(LISTENER_NAME, { method: 'GET', path: '/v1/models' })
    assert.equal(cached.status, 200)
    const list = JSON.parse(cached.body).data
    assert.equal(list.length, 4)
    assert.deepEqual(list[0].reasoning_levels, ['low', 'medium', 'high', 'xhigh', 'max'])
  }
  assert.equal(modelsCalls, callsAfterStart, 'cached /models must not hit slow upstream on each probe')

  // 无缓存的全新实例且上游 503：如实透传 503 与上游错误原因，不伪造空模型列表。
  // 理由：缓存只解决「已有缓存后上游慢/抖」，首次冷启动仍须如实反映上游不可用。
  const cold = loadPlugin(root, {
    fetch: () => ({ status: 503, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ error: { message: 'upstream down' } }) }),
  })
  const failed = await cold.request(LISTENER_NAME, { method: 'GET', path: '/v1/models' })
  assert.equal(failed.status, 503)
  assert.match(failed.body, /upstream down/)
})

test('skips providers.register after script reload when provider already exists at same baseUrl', async () => {
  // 先跑一次正常脚本，拿到监听器 URL
  const first = loadPlugin(root, {
    fetch: () => ({ status: 200, body: JSON.stringify(sampleUpstreamModels()) }),
  })
  await waitFor(() => first.providers.size === 1, 'first provider registration')
  const firstProvider = [...first.providers.values()][0]

  // 模拟脚本重新加载（reload_plugin / Kettu 重启）：宿主 providers.list 里已经有该供应商且带模型
  const reloaded = loadPlugin(root, {
    providers: [
      {
        id: 'p123456789abc-opencodex',
        name: 'OpenCodex 桥',
        kind: 'plugin',
        presetId: null,
        isLocal: true,
        endpoints: { chat: firstProvider.baseUrl },
        models: firstProvider.models.map((m) => m.id),
      },
    ],
    fetch: () => ({ status: 200, body: JSON.stringify(sampleUpstreamModels()) }),
  })
  await waitFor(() => reloaded.statuses.some((s) => String(s).includes('运行中')), 'running status on reload')
  assert.equal(reloaded.providers.size, 0, 'reload must not call providers.register again and wipe reasoningLevels')
})

test('uses custom provider_name on register and falls back to default when blank', async () => {
  const custom = loadPlugin(root, {
    settings: { provider_name: '  我的   OCX  ' },
    fetch: () => ({ status: 200, body: JSON.stringify(sampleUpstreamModels()) }),
  })
  await waitFor(() => custom.providers.size === 1, 'custom name provider registration')
  assert.equal([...custom.providers.values()][0].name, '我的 OCX')

  const blank = loadPlugin(root, {
    settings: { provider_name: '   ' },
    fetch: () => ({ status: 200, body: JSON.stringify(sampleUpstreamModels()) }),
  })
  await waitFor(() => blank.providers.size === 1, 'default name provider registration')
  assert.equal([...blank.providers.values()][0].name, 'OpenCodex 桥')
})

test('renames registered provider via providers.update without re-registering models', async () => {
  const plugin = loadPlugin(root, {
    fetch: () => ({ status: 200, body: JSON.stringify(sampleUpstreamModels()) }),
  })
  await waitFor(() => plugin.providers.size === 1, 'provider registration')
  const key = [...plugin.providers.keys()][0]
  const before = plugin.providers.get(key)

  // 连续输入两次：防抖计时器只让最后一次生效
  plugin.setSetting('provider_name', '中间名')
  await plugin.emit('settings.changed', { key: 'provider_name', secret: false, value: '中间名' })
  plugin.setSetting('provider_name', 'OCX 自定义')
  await plugin.emit('settings.changed', { key: 'provider_name', secret: false, value: 'OCX 自定义' })
  await plugin.advance(100)
  assert.equal(plugin.providers.get(key).name, 'OpenCodex 桥', 'debounce must not rename before 600ms')
  await plugin.advance(600)
  await waitFor(() => plugin.providers.get(key).name === 'OCX 自定义', 'provider rename')

  assert.equal(plugin.providers.get(key).baseUrl, before.baseUrl)
  assert.equal(plugin.providers.get(key).models.length, before.models.length)
  assert.ok(plugin.statuses.some((s) => String(s).includes('已改名为「OCX 自定义」')))
  assert.ok(!plugin.statuses.some((s) => String(s).includes('中间名')))

  // 清空名称恢复默认名
  plugin.setSetting('provider_name', '')
  await plugin.emit('settings.changed', { key: 'provider_name', secret: false, value: '' })
  await plugin.advance(700)
  await waitFor(() => plugin.providers.get(key).name === 'OpenCodex 桥', 'restore default name')
})
