/**
 * OpenAI-compatible gateway — POST /v1/chat/completions
 *
 * 流程：
 *   1. 从 header `x-user-id` 或 body.user 提取 userId
 *   2. 调 engine.getContextPacket() 拿叙事上下文
 *   3. 注入到 messages 头部（紧跟第一条 system 之后）
 *   4. 转发到真实 LLM API（GATEWAY_API_BASE / GATEWAY_API_KEY）
 *   5. 原样返回 OpenAI 格式响应（支持 stream: true）
 *   6. 后台自动 ingest 用户最后一条消息
 *
 * 环境变量：
 *   GATEWAY_API_BASE   真实 LLM 的 base URL（如 https://api.openai.com）
 *   GATEWAY_API_KEY    真实 LLM 的 API Key
 *   GATEWAY_TIMEOUT_MS 转发超时毫秒数（默认 120000）
 */
import type { IncomingMessage, ServerResponse } from 'node:http'
import { request as httpsRequest } from 'node:https'
import { request as httpRequest } from 'node:http'
import type { EngineManager } from './manager'

const API_BASE = () => process.env.GATEWAY_API_BASE || ''
const API_KEY = () => process.env.GATEWAY_API_KEY || ''
const TIMEOUT = () => Number(process.env.GATEWAY_TIMEOUT_MS || 120_000)

/** 从请求中提取 userId：优先 header，其次 body.user */
function extractUserId(req: IncomingMessage, body: Record<string, unknown>): string {
  const fromHeader = req.headers['x-user-id']
  if (fromHeader) return Array.isArray(fromHeader) ? fromHeader[0] : fromHeader
  if (typeof body.user === 'string' && body.user) return body.user
  return 'default'
}

interface ChatMessage {
  role: string
  content: string | null
  [key: string]: unknown
}

/** 注入叙事上下文到 messages 中 */
function injectContext(messages: ChatMessage[], contextText: string): ChatMessage[] {
  if (!contextText) return messages

  const injected: ChatMessage = {
    role: 'system',
    content: `〔叙事上下文 · 衔枝记忆引擎注入，非用户原话〕\n${contextText}\n〔上下文结束〕`,
  }

  // 找到第一条 system 之后插入；没有 system 就放最前面
  const firstNonSystem = messages.findIndex((m) => m.role !== 'system')
  if (firstNonSystem <= 0) {
    return [injected, ...messages]
  }
  return [
    ...messages.slice(0, firstNonSystem),
    injected,
    ...messages.slice(firstNonSystem),
  ]
}

/** 提取用户最后一条消息的文本（用于 ingest） */
function lastUserText(messages: ChatMessage[]): string {
  for (let i = messages.length - 1; i >= 0; i--) {
    if (messages[i].role === 'user') {
      const c = messages[i].content
      return typeof c === 'string' ? c : ''
    }
  }
  return ''
}

/** 转发请求到真实 LLM（非流式） */
async function forwardNonStream(
  apiBase: string,
  apiKey: string,
  payload: Record<string, unknown>,
): Promise<{ status: number; headers: Record<string, string>; body: string }> {
  return new Promise((resolve, reject) => {
    const url = new URL('/v1/chat/completions', apiBase)
    const isHttps = url.protocol === 'https:'
    const doRequest = isHttps ? httpsRequest : httpRequest

    const proxyReq = doRequest(
      url,
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${apiKey}`,
        },
        timeout: TIMEOUT(),
      },
      (proxyRes) => {
        const chunks: Buffer[] = []
        proxyRes.on('data', (c: Buffer) => chunks.push(c))
        proxyRes.on('end', () => {
          const resHeaders: Record<string, string> = {}
          for (const [k, v] of Object.entries(proxyRes.headers)) {
            if (typeof v === 'string') resHeaders[k] = v
          }
          resolve({
            status: proxyRes.statusCode ?? 502,
            headers: resHeaders,
            body: Buffer.concat(chunks).toString('utf8'),
          })
        })
      },
    )

    proxyReq.on('error', reject)
    proxyReq.on('timeout', () => {
      proxyReq.destroy()
      reject(new Error('gateway upstream timeout'))
    })
    proxyReq.end(JSON.stringify(payload))
  })
}

/** 转发请求到真实 LLM（流式，pipe 回客户端） */
function forwardStream(
  apiBase: string,
  apiKey: string,
  payload: Record<string, unknown>,
  clientRes: ServerResponse,
): Promise<string> {
  return new Promise((resolve, reject) => {
    const url = new URL('/v1/chat/completions', apiBase)
    const isHttps = url.protocol === 'https:'
    const doRequest = isHttps ? httpsRequest : httpRequest

    const proxyReq = doRequest(
      url,
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${apiKey}`,
        },
        timeout: TIMEOUT(),
      },
      (proxyRes) => {
        // 把上游的 SSE 头原样转给客户端
        clientRes.writeHead(proxyRes.statusCode ?? 200, {
          'Content-Type': proxyRes.headers['content-type'] || 'text/event-stream',
          'Cache-Control': 'no-cache',
          Connection: 'keep-alive',
          'Transfer-Encoding': 'chunked',
        })

        // 收集完整回复文本（从 SSE delta 中拼接）
        let fullReply = ''
        let buffer = ''

        proxyRes.on('data', (chunk: Buffer) => {
          const text = chunk.toString('utf8')
          clientRes.write(chunk)

          // 解析 SSE 数据提取 delta content
          buffer += text
          const lines = buffer.split('\n')
          buffer = lines.pop() ?? ''
          for (const line of lines) {
            if (!line.startsWith('data: ')) continue
            const data = line.slice(6).trim()
            if (data === '[DONE]') continue
            try {
              const parsed = JSON.parse(data)
              const delta = parsed?.choices?.[0]?.delta?.content
              if (typeof delta === 'string') fullReply += delta
            } catch { /* 忽略非 JSON 行 */ }
          }
        })

        proxyRes.on('end', () => {
          clientRes.end()
          resolve(fullReply)
        })

        proxyRes.on('error', (err) => {
          clientRes.end()
          reject(err)
        })
      },
    )

    proxyReq.on('error', (err) => {
      if (!clientRes.headersSent) {
        clientRes.writeHead(502, { 'Content-Type': 'application/json' })
        clientRes.end(JSON.stringify({ error: { message: err.message } }))
      }
      reject(err)
    })

    proxyReq.on('timeout', () => {
      proxyReq.destroy()
      const err = new Error('gateway upstream timeout')
      if (!clientRes.headersSent) {
        clientRes.writeHead(504, { 'Content-Type': 'application/json' })
        clientRes.end(JSON.stringify({ error: { message: err.message } }))
      }
      reject(err)
    })

    proxyReq.end(JSON.stringify(payload))
  })
}

/** 网关主处理函数 */
export async function handleGateway(
  req: IncomingMessage,
  res: ServerResponse,
  body: Record<string, unknown>,
  manager: EngineManager,
): Promise<void> {
  const apiBase = API_BASE()
  const apiKey = API_KEY()

  if (!apiBase || !apiKey) {
    res.writeHead(503, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({
      error: {
        message: 'Gateway not configured: set GATEWAY_API_BASE and GATEWAY_API_KEY',
        type: 'server_error',
      },
    }))
    return
  }

  // 1. 提取 userId
  const userId = extractUserId(req, body)

  // 2. 获取叙事上下文
  const engine = manager.get(userId)
  const packet = engine.getContextPacket(userId)

  // 3. 注入上下文到 messages
  const originalMessages = (Array.isArray(body.messages) ? body.messages : []) as ChatMessage[]
  const enrichedMessages = injectContext(originalMessages, packet.promptText)

  // 4. 构造转发 payload（保留原始参数，替换 messages）
  const forwardPayload: Record<string, unknown> = { ...body, messages: enrichedMessages }
  delete forwardPayload.user // 不转发 user 字段给上游

  // 5. 提取用户最后一条消息（用于后台 ingest）
  const userText = lastUserText(originalMessages)

  // 6. 转发
  const isStream = !!body.stream

  if (isStream) {
    try {
      await forwardStream(apiBase, apiKey, forwardPayload, res)
    } catch (err) {
      console.error('[gateway] stream error:', err instanceof Error ? err.message : err)
    }
  } else {
    try {
      const upstream = await forwardNonStream(apiBase, apiKey, forwardPayload)
      res.writeHead(upstream.status, { 'Content-Type': 'application/json; charset=utf-8' })
      res.end(upstream.body)
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      res.writeHead(502, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ error: { message: `Gateway error: ${msg}`, type: 'server_error' } }))
      return
    }
  }

  // 7. 后台自动 ingest 用户最后一条消息（不阻塞响应）
  if (userText && userText.length <= 4000) {
    manager.withLock(userId, (e) => e.ingest(userText)).catch((err) => {
      console.error('[gateway] auto-ingest failed:', err instanceof Error ? err.message : err)
    })
  }
}
