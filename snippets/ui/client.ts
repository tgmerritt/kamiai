// Transport-agnostic UI client for kamiai settings and inference endpoints.
// Works with both REST backends (fetch) and desktop IPC bridges (such as Tauri invoke).

import type {
  ConnectionStatus,
  ConnectionTestResult,
  FallbackQuote,
  InferUiResult,
  UiConfig,
} from './types'

export interface KamiaiUiClient {
  getConfig(): Promise<UiConfig>
  saveConfig(config: UiConfig): Promise<UiConfig>
  listConnections(): Promise<ConnectionStatus[]>
  saveKey(service: string, key: string): Promise<void>
  removeKey(service: string): Promise<void>
  addServer(payload: { address: string; name?: string; key?: string }): Promise<ConnectionStatus[]>
  removeServer(idOrUrl: string): Promise<ConnectionStatus[]>
  testConnection(endpointId: string, modelId?: string): Promise<ConnectionTestResult>
  infer(payload: { prompt: string; system?: string; consent_granted?: boolean }): Promise<InferUiResult>
}

export interface RestClientOptions {
  basePath?: string
  headers?: () => Record<string, string>
}

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init)
  if (res.status === 402) {
    // Standard HTTP status used by snippets/backend/axum_routes.rs for ConsentRequired.
    return (await res.json()) as T
  }
  if (!res.ok) {
    const text = await res.text()
    let message = text || `HTTP ${res.status}`
    try {
      const parsed = JSON.parse(text) as { error?: string }
      if (parsed.error) message = parsed.error
    } catch {
      // Keep plain-text error body.
    }
    throw new Error(message)
  }
  if (res.status === 204) return undefined as T
  return (await res.json()) as T
}

/** Creates a REST client bound to `/api/kamiai/*` (matches snippets/backend/axum_routes.rs). */
export function createRestClient(options: RestClientOptions = {}): KamiaiUiClient {
  const base = (options.basePath ?? '/api/kamiai').replace(/\/$/, '')
  const headers = (extra?: Record<string, string>) => ({
    'content-type': 'application/json',
    ...(options.headers ? options.headers() : {}),
    ...(extra ?? {}),
  })

  return {
    getConfig: () => requestJson<UiConfig>(`${base}/config`, { headers: headers() }),
    saveConfig: (config) =>
      requestJson<UiConfig>(`${base}/config`, {
        method: 'PUT',
        headers: headers(),
        body: JSON.stringify(config),
      }),
    listConnections: () => requestJson<ConnectionStatus[]>(`${base}/connections`, { headers: headers() }),
    saveKey: async (service, key) => {
      await requestJson<void>(`${base}/keys/${encodeURIComponent(service)}`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify({ key }),
      })
    },
    removeKey: async (service) => {
      await requestJson<void>(`${base}/keys/${encodeURIComponent(service)}`, {
        method: 'DELETE',
        headers: headers(),
      })
    },
    addServer: (payload) =>
      requestJson<ConnectionStatus[]>(`${base}/servers`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify(payload),
      }),
    removeServer: (idOrUrl) =>
      requestJson<ConnectionStatus[]>(`${base}/servers`, {
        method: 'DELETE',
        headers: headers(),
        body: JSON.stringify({ id: idOrUrl }),
      }),
    testConnection: (endpointId, modelId) =>
      requestJson<ConnectionTestResult>(`${base}/test`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify({ endpoint_id: endpointId, model_id: modelId ?? null }),
      }),
    infer: (payload) =>
      requestJson<InferUiResult>(`${base}/infer`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify(payload),
      }),
  }
}

export type InvokeFn = <T>(cmd: string, args?: Record<string, unknown>) => Promise<T>

/** Creates a desktop IPC client bound to Tauri commands (matches snippets/backend/tauri_commands.rs). */
export function createIpcClient(invoke: InvokeFn): KamiaiUiClient {
  return {
    getConfig: () => invoke<UiConfig>('kamiai_get_config'),
    saveConfig: (config) => invoke<UiConfig>('kamiai_save_config', { config }),
    listConnections: () => invoke<ConnectionStatus[]>('kamiai_connections'),
    saveKey: (service, key) => invoke<void>('kamiai_save_key', { service, key }),
    removeKey: (service) => invoke<void>('kamiai_remove_key', { service }),
    addServer: (payload) => invoke<ConnectionStatus[]>('kamiai_add_server', payload),
    removeServer: (idOrUrl) => invoke<ConnectionStatus[]>('kamiai_remove_server', { id: idOrUrl }),
    testConnection: (endpointId, modelId) =>
      invoke<ConnectionTestResult>('kamiai_test_connection', {
        endpointId,
        modelId: modelId ?? null,
      }),
    infer: (payload) => invoke<InferUiResult>('kamiai_infer', payload),
  }
}

/**
 * Runs an inference call and invokes `onConsent` if kamiai returns `consent_required`.
 * Retries once with `consent_granted: true` only when the user approves.
 */
export async function inferWithConsent(
  client: KamiaiUiClient,
  prompt: string,
  onConsent: (quote: FallbackQuote) => Promise<boolean>,
  system?: string,
): Promise<InferUiResult | null> {
  const first = await client.infer({ prompt, system, consent_granted: false })
  if (first.status === 'ok') return first
  const approved = await onConsent(first.quote)
  if (!approved) return null
  return client.infer({ prompt, system, consent_granted: true })
}
