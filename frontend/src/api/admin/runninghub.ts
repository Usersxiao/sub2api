import { apiClient } from '../client'

export type RunningHubTier = 'consumer' | 'enterprise'
export type RunningHubWorkflowStatus = 'draft' | 'enabled' | 'disabled' | 'broken'

export interface RunningHubAccount {
  id: number
  name: string
  tier: RunningHubTier
  api_key_last4: string
  max_concurrency: number
  enabled: boolean
  in_flight: number
  upstream_task_counts: number
  point_balance?: number | null
  point_checked_at?: string | null
  member_plan?: string
  member_expires_at?: string | null
  paused_reason?: string
  seven_day_points: number
}

export interface RunningHubAccountCreateRequest {
  name: string
  tier: RunningHubTier
  api_key: string
  max_concurrency: number
  member_plan?: string
  member_expires_at?: string | null
  point_balance?: number | null
}

export interface RunningHubAccountUpdateRequest {
  name?: string
  max_concurrency?: number
  enabled?: boolean
  api_key?: string
  member_plan?: string
  member_expires_at?: string | null
  paused_reason?: string
  point_balance?: number | null
}

export interface RunningHubAccountRenewal {
  id?: number
  account_id: number
  member_plan: string
  points_purchased: number
  cost_cny: number
  expired_loss_points: number
  expires_at?: string | null
  note: string
  created_at?: string
}

export interface RunningHubSettings {
  consumer_enabled: boolean
  enterprise_enabled: boolean
  yuan_to_coin: number
  point_cost_cny: number
  point_markup: number
  daily_platform_limit: number
  default_user_daily_limit: number
  low_account_points_threshold: number
  feature_enabled: boolean
  feature_group_ids: number[]
  webhook_base_url: string
  model_points_enabled: boolean
  model_points_per_cny: number
  model_usd_to_cny: number
}

export interface RunningHubNode {
  nodeId: string
  nodeName?: string
  fieldName: string
  fieldValue: unknown
  fieldType?: string
  description?: string
  [key: string]: unknown
}

export interface RHFormSelectOption {
  value: string
  label: string
}

export interface RHFormFieldLimits {
  maxBytes?: number
  maxSeconds?: number
  minEdge?: number
  maxEdge?: number
  maxLength?: number
}

export interface RHFormField {
  key: string
  node: string
  field: string
  type: 'image' | 'audio' | 'video' | 'text' | 'number' | 'select'
  label: string
  description?: string
  required?: boolean
  default?: unknown
  min?: number
  max?: number
  step?: number
  options?: RHFormSelectOption[]
  limits?: RHFormFieldLimits
}

export interface RHFormSchema {
  version: number
  fields: RHFormField[]
  output?: { kind: string; watermark?: string }
}

export interface RHFixedNode {
  nodeId: string
  fieldName: string
  fieldValue: unknown
}

export interface RHWorkflowLimits {
  maxAudioSeconds?: number
  maxVideoSeconds?: number
  maxResolution?: number
  maxFileBytes?: number
}

export interface RHWorkflowStats {
  sampleCount?: number
  costTimeP50?: number
  costTimeP90?: number
  pointsP50?: number
  pointsP90?: number
  pointsPerInputSecP50?: number
  pointsPerInputSecP90?: number
  costSecPerInputSecP50?: number
}

export interface RHExampleMedia {
  coverUrl?: string
  previewVideoUrl?: string
  sampleImageUrl?: string
  sampleAudioUrl?: string
}

export interface RunningHubWorkflow {
  id: number
  webapp_id: string
  name: string
  description: string
  cover_url: string
  instance_type: string
  estimated_rh: number
  hold_factor: number
  avg_running_seconds: number
  node_info_list: RunningHubNode[]
  form_schema: RHFormSchema
  fixed_nodes: RHFixedNode[]
  upstream_hash: string
  status: RunningHubWorkflowStatus
  has_access_password: boolean
  limits: RHWorkflowLimits
  stats: RHWorkflowStats
  example_media: RHExampleMedia
  enabled: boolean
  sort_order: number
  category: string
  group_ids: number[]
}

export interface RunningHubWorkflowCreateRequest {
  webapp_id: string
  name?: string
  description?: string
  instance_type?: string
  estimated_rh?: number
  hold_factor?: number
  category?: string
  access_password?: string
  group_ids?: number[]
}

export type RunningHubWorkflowUpdateRequest = Partial<
  Omit<RunningHubWorkflow, 'id' | 'webapp_id' | 'upstream_hash' | 'has_access_password'>
> & {
  access_password?: string
}

export interface RunningHubMedia {
  id: string
  ref: string
  file_name: string
  content_type: string
  file_type: string
  size_bytes: number
  duration_seconds?: number
  width?: number
  height?: number
}

export interface RunningHubPointPackage {
  id: number
  name: string
  description: string
  points: number
  bonus_points: number
  total_points: number
  price_cny: number
  validity_days: number
  enabled: boolean
  sale_paused: boolean
  sort_order: number
}

export interface RunningHubCreditLot {
  id: number
  user_id: number
  source: string
  order_id?: string
  points: number
  remaining: number
  held: number
  expires_at: string
  expired_at?: string
  created_at: string
}

export interface RunningHubCreditLedgerItem {
  id: number
  user_id: number
  task_id?: string
  op: string
  amount: number
  balance_after: number
  request_id: string
  note?: string
  created_at: string
}

export interface RunningHubUserCreditsDetail {
  rh_credits: number
  expiring_soon: number
  earliest_expires_at?: string
  lots?: RunningHubCreditLot[]
}

export interface RunningHubAdminTask {
  id: string
  user_id: number
  app_id: string
  workflow_name?: string
  status: string
  stage: string
  queue_state?: string
  reserved_rh: number
  actual_rh?: number
  rate_multiplier?: number
  settle_mode?: string
  upstream_points?: number
  cost_seconds?: number
  error_code?: string
  error?: string
  failure_reason?: string
  mirror_pending?: boolean
  account_id?: number
  account_name?: string
  created_at: string
  started_at?: string
  settled_at?: string
}

export interface RunningHubObservabilityMetrics {
  submits_total: number
  queue_length: number
  avg_queue_wait_seconds: number
  pool_total_concurrency: number
  pool_in_flight: number
  pool_remaining_points: number
  upstream_605_count: number
  upstream_421_count: number
  external_occupancy_alerts: number
  mirror_failures: number
  failure_rate_24h: number
  webhook_arrival_rate_24h: number
  avg_settle_latency_seconds: number
  today_upstream_points: number
  today_charged_points: number
}

export interface RunningHubAlert {
  code: string
  severity: string
  title: string
  detail: string
  created_at: string
}

export interface RunningHubBusinessReport {
  user_unconsumed_points: number
  pool_remaining_points: number
  pool_earliest_expires_at?: string
  avg_daily_upstream_points_7d: number
  pool_available_days?: number
  pool_points_purchased: number
  pool_points_consumed: number
  pool_points_expired_loss: number
  pool_purchase_cost_cny: number
  package_revenue_cny: number
  payment_channel_fee_cny: number
  gross_profit_cny: number
  failure_rate: number
  daily: Array<{
    day: string
    package_revenue_cny: number
    upstream_points: number
    charged_points: number
    pool_cost_cny: number
    gross_profit_cny: number
    task_count: number
    failed_count: number
  }>
  apps: Array<{
    app_id: string
    app_name: string
    status: string
    task_count: number
    failure_rate: number
    cost_time_p50: number
    cost_time_p90: number
    points_p50: number
    points_p90: number
    charged_points: number
  }>
}

export interface RunningHubAccountReconciliation {
  id: number
  account_id: number
  account_name: string
  day: string
  start_balance?: number
  end_balance?: number
  purchased_points: number
  expired_points: number
  task_upstream_points: number
  diff_points: number
  diff_ratio: number
  alerted: boolean
  created_at: string
}

const base = '/admin/runninghub'

// ── Settings ──────────────────────────────────────────────────────────────────

export async function getSettings(): Promise<RunningHubSettings> {
  const { data } = await apiClient.get<RunningHubSettings>(`${base}/settings`)
  return data
}

export async function updateSettings(req: RunningHubSettings): Promise<RunningHubSettings> {
  const { data } = await apiClient.put<RunningHubSettings>(`${base}/settings`, req)
  return data
}

// ── Accounts & Renewals ───────────────────────────────────────────────────────

export async function listAccounts(): Promise<RunningHubAccount[]> {
  const { data } = await apiClient.get<RunningHubAccount[] | null>(`${base}/accounts`)
  return data ?? []
}

export async function addAccount(req: RunningHubAccountCreateRequest): Promise<{ id: number }> {
  const { data } = await apiClient.post<{ id: number }>(`${base}/accounts`, req)
  return data
}

export async function updateAccount(id: number, req: RunningHubAccountUpdateRequest): Promise<void> {
  await apiClient.patch(`${base}/accounts/${id}`, req)
}

export async function deleteAccount(id: number): Promise<void> {
  await apiClient.delete(`${base}/accounts/${id}`)
}

export async function syncAccount(id: number): Promise<void> {
  await apiClient.post(`${base}/accounts/${id}/sync`)
}

export async function listAccountRenewals(accountId?: number): Promise<RunningHubAccountRenewal[]> {
  const { data } = await apiClient.get<RunningHubAccountRenewal[] | null>(`${base}/accounts/renewals`, {
    params: accountId ? { account_id: accountId } : undefined,
  })
  return data ?? []
}

export async function addAccountRenewal(
  accountId: number,
  req: Omit<RunningHubAccountRenewal, 'id' | 'account_id' | 'created_at'>,
): Promise<RunningHubAccountRenewal> {
  const { data } = await apiClient.post<RunningHubAccountRenewal>(`${base}/accounts/${accountId}/renewals`, req)
  return data
}

// ── Workflows ─────────────────────────────────────────────────────────────────

export async function listWorkflows(): Promise<RunningHubWorkflow[]> {
  const { data } = await apiClient.get<RunningHubWorkflow[] | null>(`${base}/workflows`)
  return data ?? []
}

export async function createWorkflow(req: RunningHubWorkflowCreateRequest): Promise<RunningHubWorkflow> {
  const { data } = await apiClient.post<RunningHubWorkflow>(`${base}/workflows`, req)
  return data
}

export async function updateWorkflow(
  id: number,
  req: RunningHubWorkflowUpdateRequest,
): Promise<RunningHubWorkflow> {
  const { data } = await apiClient.patch<RunningHubWorkflow>(`${base}/workflows/${id}`, req)
  return data
}

export async function refreshWorkflow(id: number): Promise<RunningHubWorkflow> {
  const { data } = await apiClient.post<RunningHubWorkflow>(`${base}/workflows/${id}/refresh`)
  return data
}

export async function testRunWorkflow(
  id: number,
  req: { inputs?: Record<string, unknown>; input_seconds?: number },
): Promise<{
  upstream_task_id: string
  status: string
  charged_points?: number
  cost_seconds?: number
  stats: RHWorkflowStats
}> {
  const { data } = await apiClient.post(`${base}/workflows/${id}/test-run`, req, {
    timeout: 15 * 60 * 1000,
  })
  return data
}

export interface RunningHubOfficialSubCategory {
  id: string
  name: string
  name_en?: string
}

export interface RunningHubOfficialCategory {
  id: string
  name: string
  name_en?: string
  children: RunningHubOfficialSubCategory[]
}

export interface RunningHubSyncOfficialRequest {
  category?: string
  per_category?: number
  limit?: number
  auto_enable?: boolean
}

export interface RunningHubSyncOfficialResult {
  synced_count: number
  created_count: number
  updated_count: number
  failed_count: number
}

export async function listOfficialCategories(refresh = false): Promise<RunningHubOfficialCategory[]> {
  const { data } = await apiClient.get<RunningHubOfficialCategory[] | null>(`${base}/categories`, {
    params: refresh ? { refresh: '1' } : undefined,
  })
  return data ?? []
}

export async function syncOfficialWorkflows(
  req: RunningHubSyncOfficialRequest,
): Promise<RunningHubSyncOfficialResult> {
  const { data } = await apiClient.post<RunningHubSyncOfficialResult>(`${base}/workflows/sync-official`, req, {
    timeout: 5 * 60 * 1000,
  })
  return data
}

export async function checkWorkflowDrift(): Promise<{ broken_count: number }> {
  const { data } = await apiClient.post<{ broken_count: number }>(`${base}/workflows/check-drift`)
  return data
}

export async function deleteWorkflow(id: number): Promise<void> {
  await apiClient.delete(`${base}/workflows/${id}`)
}

export async function uploadMedia(file: File): Promise<RunningHubMedia> {
  const form = new FormData()
  form.append('file', file)
  const { data } = await apiClient.post<RunningHubMedia>(`${base}/media`, form, {
    headers: { 'Content-Type': 'multipart/form-data' },
    timeout: 10 * 60 * 1000,
  })
  return data
}

export async function getMediaFile(id: string): Promise<Blob> {
  const { data } = await apiClient.get<Blob>(`${base}/media/${encodeURIComponent(id)}/file`, {
    responseType: 'blob',
    timeout: 10 * 60 * 1000,
  })
  return data
}

// ── User Credits & Ledger ─────────────────────────────────────────────────────

export async function getUserCredits(userId: number): Promise<RunningHubUserCreditsDetail> {
  const { data } = await apiClient.get<RunningHubUserCreditsDetail>(`${base}/users/${userId}/rh-credits`)
  return data
}

export async function grantRHCredits(
  userId: number,
  amount: number,
  note?: string,
  validityDays = 31,
): Promise<{ rh_credits: number; lot_id?: number }> {
  const { data } = await apiClient.post<{ rh_credits: number; lot_id?: number }>(
    `${base}/users/${userId}/rh-credits`,
    { amount, note, validity_days: validityDays },
  )
  return data
}

export async function adjustUserCredits(
  userId: number,
  delta: number,
  note: string,
): Promise<{ rh_credits: number }> {
  const { data } = await apiClient.post<{ rh_credits: number }>(
    `${base}/users/${userId}/rh-credits/adjust`,
    { delta, note },
  )
  return data
}

export async function listUserCreditLedger(
  userId: number,
  page = 1,
  pageSize = 20,
): Promise<{ items: RunningHubCreditLedgerItem[]; total: number }> {
  const { data } = await apiClient.get<{ items: RunningHubCreditLedgerItem[]; total: number }>(
    `${base}/users/${userId}/rh-credits/ledger`,
    { params: { page, page_size: pageSize } },
  )
  return { items: data?.items ?? [], total: data?.total ?? 0 }
}

// ── Point Packages ────────────────────────────────────────────────────────────

export async function listPointPackages(): Promise<RunningHubPointPackage[]> {
  const { data } = await apiClient.get<RunningHubPointPackage[] | null>(`${base}/point-packages`)
  return data ?? []
}

export async function createPointPackage(
  req: Partial<RunningHubPointPackage>,
): Promise<RunningHubPointPackage> {
  const { data } = await apiClient.post<RunningHubPointPackage>(`${base}/point-packages`, req)
  return data
}

export async function updatePointPackage(
  id: number,
  req: Partial<RunningHubPointPackage>,
): Promise<RunningHubPointPackage> {
  const { data } = await apiClient.patch<RunningHubPointPackage>(`${base}/point-packages/${id}`, req)
  return data
}

export async function deletePointPackage(id: number): Promise<void> {
  await apiClient.delete(`${base}/point-packages/${id}`)
}

// ── Admin Tasks, Reports, Metrics, Alerts & Reconciliation ───────────────────

export async function listAdminTasks(params: {
  user_id?: number
  app_id?: string
  status?: string
  account_id?: number
  page?: number
  page_size?: number
}): Promise<{ items: RunningHubAdminTask[]; total: number }> {
  const { data } = await apiClient.get<{ items: RunningHubAdminTask[]; total: number }>(
    `${base}/tasks`,
    { params },
  )
  return { items: data?.items ?? [], total: data?.total ?? 0 }
}

export async function refundAdminTask(taskId: string, reason: string): Promise<{ rh_credits: number }> {
  const { data } = await apiClient.post<{ rh_credits: number }>(`${base}/tasks/${taskId}/refund`, { reason })
  return data
}

export async function getMetrics(): Promise<RunningHubObservabilityMetrics> {
  const { data } = await apiClient.get<RunningHubObservabilityMetrics>(`${base}/metrics`)
  return data
}

export async function listAlerts(): Promise<RunningHubAlert[]> {
  const { data } = await apiClient.get<RunningHubAlert[] | null>(`${base}/alerts`)
  return data ?? []
}

export async function getBusinessReport(days = 30): Promise<RunningHubBusinessReport> {
  const { data } = await apiClient.get<RunningHubBusinessReport>(`${base}/reports`, { params: { days } })
  return data
}

export async function listReconciliations(limit = 60): Promise<RunningHubAccountReconciliation[]> {
  const { data } = await apiClient.get<RunningHubAccountReconciliation[] | null>(
    `${base}/reconciliations`,
    { params: { limit } },
  )
  return data ?? []
}

export async function runReconciliation(day?: string): Promise<RunningHubAccountReconciliation[]> {
  const { data } = await apiClient.post<RunningHubAccountReconciliation[] | null>(
    `${base}/reconciliations/run`,
    day ? { day } : {},
  )
  return data ?? []
}
