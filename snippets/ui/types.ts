// TypeScript types matching kamiai::ui, kamiai::policy, kamiai::provider, and kamiai::cost.

export type Api = 'openai_chat' | 'openai_responses' | 'anthropic' | 'google'

export type CostClass = 'free' | 'paid' | 'unknown'

export type Tier = 'cheap' | 'standard' | 'strong'

export type Effort = 'off' | 'low' | 'medium' | 'high' | 'max'

export type SpendPolicy =
  | 'free_only'
  | 'free_preferred_with_consent'
  | { budgeted: { limit_microdollars: number } }
  | 'unrestricted'

export type LocalityPolicy = 'local_machine_only' | 'private_network' | 'any'

export type Target =
  | 'auto'
  | { provider: string }
  | { pinned: { endpoint: string; model: string } }

export interface Policy {
  spend: SpendPolicy
  locality: LocalityPolicy
}

export interface ModelInfo {
  id: string
  name: string
  created?: number | null
  input_per_mtok?: number | null
  output_per_mtok?: number | null
  cache_read_per_mtok?: number | null
  context?: number | null
  max_output?: number | null
  vision?: boolean | null
  structured_output?: boolean | null
  tier?: Tier | null
}

export interface CustomServerConfig {
  id: string
  name: string
  base_url: string
  api: Api
  free: boolean
  locality_override?: LocalityPolicy | null
  dynamic_models: boolean
  static_models?: ModelInfo[]
  connect_timeout_ms: number
  max_concurrency?: number | null
  key_required: boolean
}

export interface PinnedModelEntry {
  endpoint_id: string
  model_id: string
  display_name?: string | null
}

/** Non-secret user preferences. Never store API keys inside UiConfig. */
export interface UiConfig {
  selected_target: Target
  policy: Policy
  default_tier: Tier
  default_effort?: Effort | null
  budget_microdollars?: number | null
  enabled_providers: string[]
  custom_servers: CustomServerConfig[]
  pinned_models: PinnedModelEntry[]
  probe_local: boolean
}

export interface UiModelOption {
  id: string
  endpoint_id: string
  model_id: string
  name: string
  place: string
  free: boolean
  cost_class: CostClass
  input_per_mtok?: number | null
  output_per_mtok?: number | null
  context?: number | null
  tier?: Tier | null
  pinned: boolean
  missing?: string | null
}

export interface ConnectionStatus {
  id: string
  name: string
  api: Api
  base_url: string
  key_service?: string | null
  has_key: boolean
  free: boolean
  locality: LocalityPolicy
  destination_summary: string
  models: UiModelOption[]
  missing?: string | null
}

export interface ConnectionTestResult {
  ok: boolean
  endpoint_id: string
  model_id?: string | null
  answered_by?: string | null
  latency_ms: number
  error?: string | null
}

export interface Estimate {
  input_tokens: number
  output_tokens: number
  cost_microdollars: number
  price_known: boolean
}

export interface FallbackQuote {
  endpoint_id: string
  model_id: string
  estimate: Estimate
  reason: string
}

export interface InferOkResult {
  status: 'ok'
  text: string
  json?: unknown
  endpoint_id: string
  model_id: string
  answered_by?: string | null
  was_free: boolean
  cost_microdollars?: number | null
  stop_reason: string
  decision_reason: string
}

export interface InferConsentResult {
  status: 'consent_required'
  quote: FallbackQuote
}

export type InferUiResult = InferOkResult | InferConsentResult

export const DEFAULT_UI_CONFIG: UiConfig = {
  selected_target: 'auto',
  policy: {
    spend: 'free_preferred_with_consent',
    locality: 'any',
  },
  default_tier: 'standard',
  default_effort: null,
  budget_microdollars: null,
  enabled_providers: [],
  custom_servers: [],
  pinned_models: [],
  probe_local: true,
}

export function usdToMicrodollars(usd: number): number {
  return Math.max(0, Math.round(usd * 1_000_000))
}

export function microdollarsToUsd(microdollars: number): number {
  return microdollars / 1_000_000
}
