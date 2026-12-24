// Browser localStorage persistence helpers for kamiai.
//
// Recommended default: store ONLY non-secret UiConfig under "kamiai:config" and keep API keys
// on your backend (PostgreSQL, MySQL, Redis, OS Keychain, or environment variables).
//
// Opt-in BYOK mode: the credential helpers below store keys under "kamiai:key:<service>".
// Only enable BYOK localStorage storage if your application explicitly warns users that
// localStorage is readable by any script on the same origin and persists on shared devices.

import { DEFAULT_UI_CONFIG, type UiConfig } from './types'

export const CONFIG_STORAGE_KEY = 'kamiai:config'
export const KEY_STORAGE_PREFIX = 'kamiai:key:'

export function loadUiConfig(): UiConfig {
  try {
    const raw = window.localStorage.getItem(CONFIG_STORAGE_KEY)
    if (!raw) return { ...DEFAULT_UI_CONFIG, policy: { ...DEFAULT_UI_CONFIG.policy } }
    const parsed = JSON.parse(raw) as Partial<UiConfig>
    return {
      ...DEFAULT_UI_CONFIG,
      ...parsed,
      policy: {
        ...DEFAULT_UI_CONFIG.policy,
        ...(parsed.policy ?? {}),
      },
      enabled_providers: parsed.enabled_providers ?? [],
      custom_servers: parsed.custom_servers ?? [],
      pinned_models: parsed.pinned_models ?? [],
    }
  } catch {
    return { ...DEFAULT_UI_CONFIG, policy: { ...DEFAULT_UI_CONFIG.policy } }
  }
}

export function saveUiConfig(config: UiConfig): void {
  window.localStorage.setItem(CONFIG_STORAGE_KEY, JSON.stringify(config))
}

export function clearUiConfig(): void {
  window.localStorage.removeItem(CONFIG_STORAGE_KEY)
}

/**
 * Opt-in BYOK helper: reads all non-empty "kamiai:key:*" values from localStorage.
 * Keys are returned indexed by service name (prefix stripped).
 */
export function loadBrowserCredentials(): Record<string, string> {
  const out: Record<string, string> = {}
  for (let i = 0; i < window.localStorage.length; i += 1) {
    const key = window.localStorage.key(i)
    if (!key || !key.startsWith(KEY_STORAGE_PREFIX)) continue
    const value = window.localStorage.getItem(key)?.trim()
    if (!value) continue
    out[key.slice(KEY_STORAGE_PREFIX.length)] = value
  }
  return out
}

export function setBrowserCredential(service: string, secret: string): void {
  const trimmed = secret.trim()
  if (!trimmed) {
    window.localStorage.removeItem(`${KEY_STORAGE_PREFIX}${service}`)
    return
  }
  window.localStorage.setItem(`${KEY_STORAGE_PREFIX}${service}`, trimmed)
}

export function removeBrowserCredential(service: string): void {
  window.localStorage.removeItem(`${KEY_STORAGE_PREFIX}${service}`)
}

/**
 * Exports a JSON snapshot accepted by kamiai::stores::LocalStorageStore::from_json.
 * Only send this over HTTPS to a backend endpoint that does not log or persist it.
 */
export function exportCredentialSnapshotJson(): string {
  return JSON.stringify({ credentials: loadBrowserCredentials() })
}
