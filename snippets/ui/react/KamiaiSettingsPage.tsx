// Accessible, dependency-free React settings page boilerplate for kamiai.
// Pair with ./kamiai-settings.css and any KamiaiUiClient (REST or IPC).

import React, { useCallback, useEffect, useState } from 'react'
import type { KamiaiUiClient } from '../client'
import {
  microdollarsToUsd,
  usdToMicrodollars,
  type ConnectionStatus,
  type ConnectionTestResult,
  type Effort,
  type FallbackQuote,
  type LocalityPolicy,
  type SpendPolicy,
  type Target,
  type Tier,
  type UiConfig,
} from '../types'
import './kamiai-settings.css'

const BUILTIN_SERVICES: Array<{ id: string; label: string }> = [
  { id: 'anthropic', label: 'Anthropic' },
  { id: 'openai', label: 'OpenAI' },
  { id: 'google', label: 'Google Gemini' },
]

function targetToValue(target: Target): string {
  if (target === 'auto') return 'auto'
  if ('provider' in target) return `provider:${target.provider}`
  return `pinned:${target.pinned.endpoint}|${target.pinned.model}`
}

function valueToTarget(value: string): Target {
  if (value === 'auto') return 'auto'
  if (value.startsWith('provider:')) return { provider: value.slice('provider:'.length) }
  if (value.startsWith('pinned:')) {
    const raw = value.slice('pinned:'.length)
    const idx = raw.indexOf('|')
    if (idx > 0) {
      return { pinned: { endpoint: raw.slice(0, idx), model: raw.slice(idx + 1) } }
    }
  }
  return 'auto'
}

function spendKind(spend: SpendPolicy): string {
  return typeof spend === 'string' ? spend : 'budgeted'
}

export interface KamiaiSettingsPageProps {
  client: KamiaiUiClient
  onSaved?: (config: UiConfig) => void
}

export function KamiaiSettingsPage({ client, onSaved }: KamiaiSettingsPageProps) {
  const [config, setConfig] = useState<UiConfig | null>(null)
  const [connections, setConnections] = useState<ConnectionStatus[]>([])
  const [tests, setTests] = useState<Record<string, ConnectionTestResult | 'running'>>({})
  const [error, setError] = useState<string>('')
  const [status, setStatus] = useState<string>('')
  const [activeKeyService, setActiveKeyService] = useState<string | null>(null)
  const [keyInput, setKeyInput] = useState('')
  const [serverAddress, setServerAddress] = useState('')
  const [serverName, setServerName] = useState('')
  const [serverKey, setServerKey] = useState('')
  const [busy, setBusy] = useState(false)

  const refresh = useCallback(async () => {
    const [cfg, conns] = await Promise.all([client.getConfig(), client.listConnections()])
    setConfig(cfg)
    setConnections(conns)
  }, [client])

  useEffect(() => {
    void refresh().catch((e: Error) => setError(e.message))
  }, [refresh])

  const updateConfig = async (next: UiConfig) => {
    setError('')
    setConfig(next)
    try {
      const saved = await client.saveConfig(next)
      setConfig(saved)
      setStatus('Settings saved.')
      onSaved?.(saved)
    } catch (e) {
      setError((e as Error).message)
    }
  }

  const handleSaveKey = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!activeKeyService || !keyInput.trim()) return
    setBusy(true)
    setError('')
    setStatus('')
    try {
      await client.saveKey(activeKeyService, keyInput.trim())
      setKeyInput('')
      setActiveKeyService(null)
      await refresh()
      setStatus('API key validated and saved.')
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  const handleRemoveKey = async (service: string) => {
    setError('')
    setStatus('')
    try {
      await client.removeKey(service)
      await refresh()
      setStatus(`Removed key for ${service}.`)
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const handleAddServer = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!serverAddress.trim()) return
    setBusy(true)
    setError('')
    setStatus('')
    try {
      const conns = await client.addServer({
        address: serverAddress.trim(),
        name: serverName.trim() || undefined,
        key: serverKey.trim() || undefined,
      })
      setConnections(conns)
      setServerAddress('')
      setServerName('')
      setServerKey('')
      setStatus('Server added.')
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  const handleRemoveServer = async (id: string) => {
    setError('')
    setStatus('')
    try {
      const conns = await client.removeServer(id)
      setConnections(conns)
      setStatus('Server removed.')
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const handleTest = async (conn: ConnectionStatus) => {
    const modelId = conn.models[0]?.model_id
    setTests((prev) => ({ ...prev, [conn.id]: 'running' }))
    try {
      const result = await client.testConnection(conn.id, modelId)
      setTests((prev) => ({ ...prev, [conn.id]: result }))
    } catch (err) {
      setTests((prev) => ({
        ...prev,
        [conn.id]: {
          ok: false,
          endpoint_id: conn.id,
          model_id: modelId ?? null,
          latency_ms: 0,
          error: (err as Error).message,
        },
      }))
    }
  }

  if (!config) {
    return (
      <section className="kamiai-settings">
        {error ? <p className="kamiai-error" role="alert">{error}</p> : <p>Loading model settings...</p>}
      </section>
    )
  }

  const spend = spendKind(config.policy.spend)
  const budgetUsd = config.budget_microdollars ? microdollarsToUsd(config.budget_microdollars) : 0
  const customIds = new Set(config.custom_servers.map((s) => s.id))

  return (
    <section className="kamiai-settings" aria-label="AI Model Settings">
      <header className="kamiai-header">
        <h2>AI Models &amp; Routing</h2>
        <p className="kamiai-muted">
          API keys stay in your credential store and are never returned to the browser.
        </p>
      </header>

      {error && <p className="kamiai-error" role="alert">{error}</p>}
      {status && <p className="kamiai-status" role="status">{status}</p>}

      <div className="kamiai-card">
        <h3>Routing &amp; Policy</h3>

        <label className="kamiai-row">
          <span>Active target</span>
          <select
            aria-label="Active target"
            value={targetToValue(config.selected_target)}
            onChange={(e) => void updateConfig({ ...config, selected_target: valueToTarget(e.target.value) })}
          >
            <option value="auto">Automatic (best eligible model)</option>
            {connections.map((conn) => (
              <optgroup key={conn.id} label={conn.name}>
                <option value={`provider:${conn.id}`}>Any model on {conn.name}</option>
                {conn.models.map((m) => (
                  <option key={m.id} value={`pinned:${m.endpoint_id}|${m.model_id}`}>
                    {m.name} ({m.free ? 'free' : 'paid'})
                  </option>
                ))}
              </optgroup>
            ))}
          </select>
        </label>

        <label className="kamiai-row">
          <span>Spend policy</span>
          <select
            aria-label="Spend policy"
            value={spend}
            onChange={(e) => {
              const kind = e.target.value
              const nextSpend: SpendPolicy =
                kind === 'budgeted'
                  ? { budgeted: { limit_microdollars: config.budget_microdollars ?? usdToMicrodollars(1) } }
                  : (kind as SpendPolicy)
              void updateConfig({ ...config, policy: { ...config.policy, spend: nextSpend } })
            }}
          >
            <option value="free_only">Free endpoints only</option>
            <option value="free_preferred_with_consent">Prefer free; ask before paid</option>
            <option value="budgeted">Allow paid up to budget</option>
            <option value="unrestricted">Unrestricted</option>
          </select>
        </label>

        {(spend === 'budgeted' || config.budget_microdollars != null) && (
          <label className="kamiai-row">
            <span>Budget cap (USD)</span>
            <input
              type="number"
              min={0}
              step={0.01}
              value={budgetUsd}
              onChange={(e) => {
                const limit = usdToMicrodollars(Number(e.target.value) || 0)
                const nextSpend: SpendPolicy =
                  spend === 'budgeted' ? { budgeted: { limit_microdollars: limit } } : config.policy.spend
                void updateConfig({
                  ...config,
                  budget_microdollars: limit > 0 ? limit : null,
                  policy: { ...config.policy, spend: nextSpend },
                })
              }}
            />
          </label>
        )}

        <label className="kamiai-row">
          <span>Data locality</span>
          <select
            aria-label="Data locality"
            value={config.policy.locality}
            onChange={(e) =>
              void updateConfig({
                ...config,
                policy: { ...config.policy, locality: e.target.value as LocalityPolicy },
              })
            }
          >
            <option value="local_machine_only">This machine only</option>
            <option value="private_network">Private network / LAN / VPN</option>
            <option value="any">Anywhere (including cloud APIs)</option>
          </select>
        </label>

        <label className="kamiai-row">
          <span>Default tier</span>
          <select
            aria-label="Default tier"
            value={config.default_tier}
            onChange={(e) => void updateConfig({ ...config, default_tier: e.target.value as Tier })}
          >
            <option value="cheap">Cheap / fast</option>
            <option value="standard">Standard</option>
            <option value="strong">Strong</option>
          </select>
        </label>

        <label className="kamiai-row">
          <span>Reasoning effort</span>
          <select
            aria-label="Reasoning effort"
            value={config.default_effort ?? ''}
            onChange={(e) =>
              void updateConfig({
                ...config,
                default_effort: (e.target.value || null) as Effort | null,
              })
            }
          >
            <option value="">Provider default</option>
            <option value="off">Off</option>
            <option value="low">Low</option>
            <option value="medium">Medium</option>
            <option value="high">High</option>
            <option value="max">Max</option>
          </select>
        </label>

        <label className="kamiai-row kamiai-checkbox">
          <input
            type="checkbox"
            checked={config.probe_local}
            onChange={(e) => void updateConfig({ ...config, probe_local: e.target.checked })}
          />
          <span>Auto-discover local OpenAI-compatible servers</span>
        </label>
      </div>

      <div className="kamiai-card">
        <h3>Connected Providers</h3>
        {connections.length === 0 && <p className="kamiai-muted">No providers configured yet.</p>}
        <ul className="kamiai-list">
          {connections.map((conn) => {
            const testState = tests[conn.id]
            const isCustom = customIds.has(conn.id)
            return (
              <li key={conn.id} className="kamiai-item">
                <div className="kamiai-item-head">
                  <strong>{conn.name}</strong>
                  <span className="kamiai-badge">{conn.free ? 'Free' : 'Paid'}</span>
                  {conn.key_service && (
                    <span className={`kamiai-badge ${conn.has_key ? 'ok' : ''}`}>
                      {conn.has_key ? 'Key stored' : 'No key'}
                    </span>
                  )}
                </div>
                <p className="kamiai-muted">{conn.destination_summary}</p>
                {conn.missing && <p className="kamiai-error">{conn.missing}</p>}
                {testState === 'running' && <p className="kamiai-muted">Testing connection...</p>}
                {testState && testState !== 'running' && (
                  <p className={testState.ok ? 'kamiai-status' : 'kamiai-error'} role="status">
                    {testState.ok
                      ? `OK in ${testState.latency_ms} ms${testState.answered_by ? ` (${testState.answered_by})` : ''}`
                      : testState.error ?? 'Connection test failed.'}
                  </p>
                )}
                <div className="kamiai-actions">
                  <button type="button" onClick={() => void handleTest(conn)}>
                    Test
                  </button>
                  {conn.key_service && (
                    <button
                      type="button"
                      onClick={() => {
                        setActiveKeyService(conn.key_service ?? null)
                        setKeyInput('')
                      }}
                    >
                      {conn.has_key ? 'Rotate key' : 'Add key'}
                    </button>
                  )}
                  {conn.key_service && conn.has_key && (
                    <button type="button" onClick={() => void handleRemoveKey(conn.key_service!)}>
                      Remove key
                    </button>
                  )}
                  {isCustom && (
                    <button type="button" onClick={() => void handleRemoveServer(conn.id)}>
                      Remove server
                    </button>
                  )}
                </div>
              </li>
            )
          })}
        </ul>
      </div>

      {activeKeyService && (
        <form className="kamiai-card" onSubmit={(e) => void handleSaveKey(e)}>
          <h3>
            API Key for{' '}
            {BUILTIN_SERVICES.find((s) => s.id === activeKeyService)?.label ?? activeKeyService}
          </h3>
          <label className="kamiai-row">
            <span>Secret key</span>
            <input
              type="password"
              autoFocus
              required
              autoComplete="off"
              value={keyInput}
              onChange={(e) => setKeyInput(e.target.value)}
            />
          </label>
          <p className="kamiai-muted">The key is validated before saving and never sent back to the UI.</p>
          <div className="kamiai-actions">
            <button type="submit" disabled={busy || !keyInput.trim()}>
              {busy ? 'Validating...' : 'Validate & save'}
            </button>
            <button type="button" onClick={() => setActiveKeyService(null)}>
              Cancel
            </button>
          </div>
        </form>
      )}

      <form className="kamiai-card" onSubmit={(e) => void handleAddServer(e)}>
        <h3>Add OpenAI-Compatible Server</h3>
        <label className="kamiai-row">
          <span>Address</span>
          <input
            type="text"
            placeholder="http://127.0.0.1:8000"
            value={serverAddress}
            onChange={(e) => setServerAddress(e.target.value)}
          />
        </label>
        <label className="kamiai-row">
          <span>Label (optional)</span>
          <input
            type="text"
            placeholder="Local GPU server"
            value={serverName}
            onChange={(e) => setServerName(e.target.value)}
          />
        </label>
        <label className="kamiai-row">
          <span>API key (optional)</span>
          <input
            type="password"
            autoComplete="off"
            value={serverKey}
            onChange={(e) => setServerKey(e.target.value)}
          />
        </label>
        <div className="kamiai-actions">
          <button type="submit" disabled={busy || !serverAddress.trim()}>
            Add server
          </button>
        </div>
      </form>
    </section>
  )
}

export interface ConsentDialogProps {
  quote: FallbackQuote
  onApprove: () => void
  onCancel: () => void
}

/** Confirmation dialog shown when kamiai returns Error::ConsentRequired(FallbackQuote). */
export function ConsentDialog({ quote, onApprove, onCancel }: ConsentDialogProps) {
  const est = quote.estimate.price_known
    ? `$${microdollarsToUsd(quote.estimate.cost_microdollars).toFixed(4)} estimated`
    : 'price unknown'

  return (
    <div className="kamiai-modal-backdrop" role="dialog" aria-modal="true" aria-label="Paid Fallback Approval">
      <div className="kamiai-card kamiai-modal">
        <h3>Approve Paid Fallback?</h3>
        <p>{quote.reason}.</p>
        <p>
          Next candidate: <strong>{quote.endpoint_id}/{quote.model_id}</strong> ({est}).
        </p>
        <div className="kamiai-actions">
          <button type="button" onClick={onCancel}>
            Cancel
          </button>
          <button type="button" onClick={onApprove}>
            Approve &amp; continue
          </button>
        </div>
      </div>
    </div>
  )
}
