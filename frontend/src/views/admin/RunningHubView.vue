<template>
  <AppLayout>
    <div class="space-y-6">
      <!-- Header -->
      <div class="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 class="text-xl font-semibold text-gray-900 dark:text-white">RunningHub AI 应用管理</h1>
          <p class="mt-1 text-sm text-gray-500 dark:text-gray-400">
            管理 AI 应用表单与上下架、会员号池调度、按月有效积分包、用户积分批次流水与经营对账。
          </p>
        </div>
        <button v-if="tab === 'accounts'" type="button" class="btn btn-primary shrink-0" @click="showAdd = true">
          <Icon name="plus" size="md" class="mr-2" />
          添加账号
        </button>
      </div>

      <!-- Tabs (§3.8) -->
      <div class="flex flex-wrap gap-1 border-b border-gray-200 dark:border-dark-600" role="tablist">
        <button
          v-for="t in tabs"
          :key="t.key"
          type="button"
          role="tab"
          :aria-selected="tab === t.key"
          class="-mb-px border-b-2 px-4 py-2 text-sm font-medium transition-colors"
          :class="tab === t.key
            ? 'border-primary-500 text-primary-600 dark:text-primary-400'
            : 'border-transparent text-gray-500 hover:text-gray-700 dark:text-gray-400 dark:hover:text-gray-200'"
          @click="tab = t.key"
        >
          {{ t.label }}
        </button>
      </div>

      <RunningHubWorkflows v-if="tab === 'workflows'" />
      <RunningHubPointPackages v-else-if="tab === 'packages'" />
      <RunningHubUserCredits v-else-if="tab === 'credits'" />
      <RunningHubTasksPanel v-else-if="tab === 'tasks'" />
      <RunningHubReportsPanel v-else-if="tab === 'reports'" />

      <!-- 号池管理 -->
      <template v-else>
        <RunningHubSettingsCard />

        <!-- Stats row -->
        <div class="grid grid-cols-2 gap-4 sm:grid-cols-5">
          <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">账号总数 / 启用</p>
            <p class="mt-1 text-2xl font-semibold tabular-nums text-gray-900 dark:text-white">
              {{ enabledCount }} / {{ accounts.length }}
            </p>
          </div>
          <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">总并发上限</p>
            <p class="mt-1 text-2xl font-semibold tabular-nums text-gray-900 dark:text-white">{{ totalConcurrency }}</p>
          </div>
          <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">当前占用</p>
            <p class="mt-1 text-2xl font-semibold tabular-nums text-amber-600 dark:text-amber-400">{{ totalInFlight }}</p>
          </div>
          <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">号池缓存总积分</p>
            <p class="mt-1 text-2xl font-semibold tabular-nums text-emerald-600 dark:text-emerald-400">
              {{ totalPoolPoints.toLocaleString() }}
            </p>
          </div>
          <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">7 日累计消耗</p>
            <p class="mt-1 text-2xl font-semibold tabular-nums text-gray-900 dark:text-white">
              {{ totalSevenDayPoints.toLocaleString() }}
            </p>
          </div>
        </div>

        <!-- Accounts table -->
        <div class="overflow-hidden rounded-lg border border-gray-200 bg-white shadow-sm dark:border-dark-600 dark:bg-dark-800">
          <div v-if="loading && !accounts.length" class="p-10 text-center text-sm text-gray-500">加载中…</div>
          <div v-else-if="!accounts.length" class="p-10 text-center text-sm text-gray-500">
            还没有账号，点击右上角添加第一个。
          </div>
          <div v-else class="overflow-x-auto">
            <table class="w-full min-w-[920px] text-left text-sm">
              <thead class="border-b border-gray-200 bg-gray-50 text-xs uppercase text-gray-500 dark:border-dark-600 dark:bg-dark-900/40 dark:text-gray-400">
                <tr>
                  <th class="px-5 py-3 font-medium">名称 / Key 末四位</th>
                  <th class="px-4 py-3 font-medium">类型 / 套餐</th>
                  <th class="px-4 py-3 font-medium">缓存积分余量</th>
                  <th class="px-4 py-3 font-medium">会员到期日</th>
                  <th class="px-4 py-3 font-medium">并发占用</th>
                  <th class="px-4 py-3 font-medium">7日消耗</th>
                  <th class="px-4 py-3 font-medium">状态</th>
                  <th class="px-5 py-3 text-right font-medium">操作</th>
                </tr>
              </thead>
              <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
                <tr v-for="a in accounts" :key="a.id" class="transition-colors hover:bg-gray-50/60 dark:hover:bg-dark-700/30">
                  <td class="px-5 py-4">
                    <div class="font-medium text-gray-900 dark:text-white">{{ a.name }}</div>
                    <div class="font-mono text-xs text-gray-400">****{{ a.api_key_last4 || '----' }}</div>
                  </td>
                  <td class="px-4 py-4">
                    <span
                      class="inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium"
                      :class="a.tier === 'consumer'
                        ? 'bg-blue-50 text-blue-700 dark:bg-blue-900/20 dark:text-blue-300'
                        : 'bg-purple-50 text-purple-700 dark:bg-purple-900/20 dark:text-purple-300'"
                    >
                      {{ a.tier === 'consumer' ? '消费级会员' : '企业级共享池' }}
                    </span>
                    <div v-if="a.member_plan" class="mt-0.5 text-xs text-gray-400">{{ a.member_plan }}</div>
                  </td>
                  <td class="px-4 py-4 tabular-nums">
                    <div class="font-medium text-gray-900 dark:text-white">
                      {{ a.point_balance != null ? a.point_balance.toLocaleString() : '-' }}
                    </div>
                    <button
                      type="button"
                      class="text-[11px] text-primary-600 hover:underline dark:text-primary-400"
                      :disabled="syncingId === a.id"
                      @click="handleSync(a)"
                    >
                      {{ syncingId === a.id ? '同步中…' : '同步余量' }}
                    </button>
                  </td>
                  <td class="px-4 py-4 text-xs text-gray-600 dark:text-gray-300">
                    {{ a.member_expires_at ? a.member_expires_at.slice(0, 10) : '-' }}
                  </td>
                  <td class="px-4 py-4">
                    <div class="flex items-center gap-2">
                      <div class="h-1.5 w-16 overflow-hidden rounded-full bg-gray-200 dark:bg-dark-600">
                        <div
                          class="h-full rounded-full transition-all duration-200"
                          :class="a.in_flight >= a.max_concurrency ? 'bg-red-500' : a.in_flight > 0 ? 'bg-amber-400' : 'bg-green-400'"
                          :style="{ width: `${Math.min(100, a.max_concurrency > 0 ? (a.in_flight / a.max_concurrency) * 100 : 0)}%` }"
                        />
                      </div>
                      <span class="tabular-nums text-xs text-gray-500 dark:text-gray-400">
                        {{ a.in_flight }}/{{ a.max_concurrency }}
                      </span>
                    </div>
                    <div v-if="a.upstream_task_counts > a.in_flight" class="mt-0.5 text-[11px] text-amber-600">
                      外部占用 {{ a.upstream_task_counts }}
                    </div>
                  </td>
                  <td class="px-4 py-4 tabular-nums text-xs text-gray-700 dark:text-gray-300">
                    {{ (a.seven_day_points || 0).toLocaleString() }}
                  </td>
                  <td class="px-4 py-4">
                    <span
                      v-if="!a.enabled"
                      class="inline-flex items-center gap-1 text-xs font-medium text-gray-400"
                    >
                      停用
                    </span>
                    <div v-else-if="a.paused_reason" class="space-y-0.5">
                      <span class="inline-flex items-center rounded bg-amber-100 px-1.5 py-0.5 text-xs font-medium text-amber-800 dark:bg-amber-900/30 dark:text-amber-300">
                        已暂停调度
                      </span>
                      <div class="max-w-[140px] truncate text-[11px] text-amber-600" :title="a.paused_reason">
                        {{ a.paused_reason }}
                      </div>
                    </div>
                    <span v-else class="inline-flex items-center gap-1.5 text-xs font-medium text-green-600 dark:text-green-400">
                      <span class="h-1.5 w-1.5 rounded-full bg-green-500" />
                      正常调度
                    </span>
                  </td>
                  <td class="px-5 py-4 text-right">
                    <div class="flex flex-wrap items-center justify-end gap-1.5">
                      <button
                        v-if="a.paused_reason"
                        type="button"
                        class="rounded px-2 py-1 text-xs text-emerald-600 hover:bg-emerald-50 dark:hover:bg-emerald-900/20"
                        @click="handleResumePaused(a)"
                      >
                        恢复调度
                      </button>
                      <button
                        type="button"
                        class="rounded px-2 py-1 text-xs text-blue-600 hover:bg-blue-50 dark:hover:bg-blue-900/20"
                        @click="openRenewal(a)"
                      >
                        续费登记
                      </button>
                      <button
                        type="button"
                        class="rounded px-2 py-1 text-xs text-gray-600 hover:bg-gray-100 dark:text-gray-300 dark:hover:bg-dark-700"
                        @click="openEdit(a)"
                      >
                        编辑
                      </button>
                      <button
                        v-if="a.enabled"
                        type="button"
                        class="rounded px-2 py-1 text-xs text-red-600 hover:bg-red-50 dark:hover:bg-red-900/20"
                        :disabled="deletingId === a.id"
                        @click="handleDelete(a)"
                      >
                        停用
                      </button>
                      <button
                        v-else
                        type="button"
                        class="rounded px-2 py-1 text-xs text-green-600 hover:bg-green-50 dark:hover:bg-green-900/20"
                        :disabled="deletingId === a.id"
                        @click="handleEnable(a)"
                      >
                        重新启用
                      </button>
                    </div>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
          <div class="flex items-center justify-between border-t border-gray-100 px-5 py-3 text-xs text-gray-500 dark:border-dark-600 dark:text-gray-400">
            <span>共 {{ accounts.length }} 个账号（优先选会员到期日最早且积分充足的账号）</span>
            <button
              type="button"
              class="flex items-center gap-1 hover:text-gray-700 dark:hover:text-gray-200"
              :disabled="loading"
              @click="load"
            >
              <Icon name="refresh" size="sm" :class="loading ? 'animate-spin' : ''" />
              刷新
            </button>
          </div>
        </div>

        <!-- 续费台账 -->
        <div v-if="renewals.length" class="overflow-hidden rounded-lg border border-gray-200 bg-white dark:border-dark-600 dark:bg-dark-800">
          <div class="border-b border-gray-100 px-5 py-3 text-sm font-semibold dark:border-dark-600">最近续费采购记录</div>
          <div class="overflow-x-auto">
            <table class="w-full text-left text-xs">
              <thead class="bg-gray-50 text-gray-500 dark:bg-dark-900/40">
                <tr>
                  <th class="px-4 py-2">账号 ID</th>
                  <th class="px-3 py-2">套餐</th>
                  <th class="px-3 py-2">购入积分</th>
                  <th class="px-3 py-2">实付金额</th>
                  <th class="px-3 py-2">上轮过期损耗</th>
                  <th class="px-3 py-2">新到期日</th>
                  <th class="px-4 py-2">备注</th>
                </tr>
              </thead>
              <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
                <tr v-for="r in renewals" :key="r.id">
                  <td class="px-4 py-2 font-mono">#{{ r.account_id }}</td>
                  <td class="px-3 py-2">{{ r.member_plan || '-' }}</td>
                  <td class="px-3 py-2 tabular-nums font-medium">{{ r.points_purchased.toLocaleString() }}</td>
                  <td class="px-3 py-2 tabular-nums">¥{{ Number(r.cost_cny).toFixed(2) }}</td>
                  <td class="px-3 py-2 tabular-nums text-rose-600">{{ r.expired_loss_points }}</td>
                  <td class="px-3 py-2">{{ r.expires_at ? r.expires_at.slice(0, 10) : '-' }}</td>
                  <td class="px-4 py-2 text-gray-500">{{ r.note || '-' }}</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <!-- Error banner -->
        <p v-if="error" class="rounded-md bg-red-50 px-4 py-3 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300" role="alert">
          {{ error }}
        </p>
      </template>
    </div>

    <!-- Add account dialog -->
    <div v-if="showAdd" class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="showAdd = false">
      <form class="w-full max-w-md rounded-xl bg-white p-6 shadow-2xl dark:bg-dark-800" @submit.prevent="handleAdd">
        <h2 class="mb-5 text-base font-semibold text-gray-900 dark:text-white">添加 RunningHub 账号</h2>
        <div class="space-y-4">
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            名称
            <input v-model="form.name" required class="input mt-1" placeholder="例如：rh-flagship-01" />
          </label>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              账号类型
              <select v-model="form.tier" class="input mt-1">
                <option value="consumer">消费级（会员积分版）</option>
                <option value="enterprise">企业级共享池</option>
              </select>
            </label>
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              会员套餐标记
              <input v-model="form.member_plan" class="input mt-1" placeholder="如：旗舰版 Pro" />
            </label>
          </div>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            API Key（AES-GCM 加密存储，列表仅显示末四位）
            <input
              v-model="form.api_key"
              required
              type="password"
              class="input mt-1 font-mono text-sm"
              placeholder="RunningHub API Key"
              autocomplete="off"
            />
          </label>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              最大并发数
              <input v-model.number="form.max_concurrency" type="number" min="1" max="100" required class="input mt-1" />
            </label>
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              会员到期日（可选）
              <input v-model="form.member_expires_at" type="date" class="input mt-1" />
            </label>
          </div>
        </div>
        <p v-if="addError" class="mt-3 text-sm text-red-600 dark:text-red-400">{{ addError }}</p>
        <div class="mt-6 flex justify-end gap-3">
          <button type="button" class="btn btn-secondary" @click="showAdd = false">取消</button>
          <button type="submit" class="btn btn-primary" :disabled="adding">{{ adding ? '添加中…' : '添加' }}</button>
        </div>
      </form>
    </div>

    <!-- Edit account dialog -->
    <div v-if="showEdit" class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="showEdit = false">
      <form class="w-full max-w-md rounded-xl bg-white p-6 shadow-2xl dark:bg-dark-800" @submit.prevent="handleEdit">
        <h2 class="mb-5 text-base font-semibold text-gray-900 dark:text-white">编辑账号</h2>
        <div class="space-y-4">
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            名称
            <input v-model="editForm.name" required class="input mt-1" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            更换 API Key（留空不修改）
            <input v-model="editForm.api_key" type="password" class="input mt-1 font-mono text-sm" autocomplete="off" />
          </label>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              最大并发数
              <input v-model.number="editForm.max_concurrency" type="number" min="1" max="100" required class="input mt-1" />
            </label>
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              会员套餐标记
              <input v-model="editForm.member_plan" class="input mt-1" />
            </label>
          </div>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            会员到期日
            <input v-model="editForm.member_expires_at" type="date" class="input mt-1" />
          </label>
        </div>
        <p v-if="editError" class="mt-3 text-sm text-red-600 dark:text-red-400">{{ editError }}</p>
        <div class="mt-6 flex justify-end gap-3">
          <button type="button" class="btn btn-secondary" @click="showEdit = false">取消</button>
          <button type="submit" class="btn btn-primary" :disabled="editing">{{ editing ? '保存中…' : '保存' }}</button>
        </div>
      </form>
    </div>

    <!-- Renewal dialog -->
    <div v-if="showRenewal" class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="showRenewal = false">
      <form class="w-full max-w-md rounded-xl bg-white p-6 shadow-2xl dark:bg-dark-800" @submit.prevent="submitRenewal">
        <h2 class="mb-4 text-base font-semibold text-gray-900 dark:text-white">登记会员续费（{{ renewalTarget?.name }}）</h2>
        <div class="space-y-3">
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm">
              套餐档位
              <input v-model="renewalForm.member_plan" required class="input mt-1" placeholder="旗舰版 Pro" />
            </label>
            <label class="block text-sm">
              购入积分
              <input v-model.number="renewalForm.points_purchased" type="number" min="1" required class="input mt-1" />
            </label>
          </div>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm">
              采购成本（元）
              <input v-model.number="renewalForm.cost_cny" type="number" min="0" step="0.01" required class="input mt-1" />
            </label>
            <label class="block text-sm">
              上轮到期损耗积分
              <input v-model.number="renewalForm.expired_loss_points" type="number" min="0" class="input mt-1" />
            </label>
          </div>
          <label class="block text-sm">
            新会员到期日
            <input v-model="renewalForm.expires_at" type="date" required class="input mt-1" />
          </label>
          <label class="block text-sm">
            备注
            <input v-model="renewalForm.note" class="input mt-1" placeholder="可选" />
          </label>
        </div>
        <div class="mt-5 flex justify-end gap-3">
          <button type="button" class="btn btn-secondary" @click="showRenewal = false">取消</button>
          <button type="submit" class="btn btn-primary" :disabled="savingRenewal">登记并恢复调度</button>
        </div>
      </form>
    </div>
  </AppLayout>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import AppLayout from '@/components/layout/AppLayout.vue'
import Icon from '@/components/icons/Icon.vue'
import RunningHubPointPackages from '@/components/admin/runninghub/RunningHubPointPackages.vue'
import RunningHubReportsPanel from '@/components/admin/runninghub/RunningHubReportsPanel.vue'
import RunningHubSettingsCard from '@/components/admin/runninghub/RunningHubSettingsCard.vue'
import RunningHubTasksPanel from '@/components/admin/runninghub/RunningHubTasksPanel.vue'
import RunningHubUserCredits from '@/components/admin/runninghub/RunningHubUserCredits.vue'
import RunningHubWorkflows from '@/components/admin/runninghub/RunningHubWorkflows.vue'
import { errMsg } from '@/components/admin/runninghub/errors'
import {
  addAccount,
  addAccountRenewal,
  deleteAccount,
  listAccountRenewals,
  listAccounts,
  syncAccount,
  updateAccount,
  type RunningHubAccount,
  type RunningHubAccountRenewal,
} from '@/api/admin/runninghub'

const tabs = [
  { key: 'workflows', label: '应用管理' },
  { key: 'accounts', label: '号池管理' },
  { key: 'packages', label: '积分售卖' },
  { key: 'credits', label: '用户积分' },
  { key: 'tasks', label: '任务管理' },
  { key: 'reports', label: '报表与对账' },
] as const
const tab = ref<(typeof tabs)[number]['key']>('workflows')

const accounts = ref<RunningHubAccount[]>([])
const renewals = ref<RunningHubAccountRenewal[]>([])
const loading = ref(false)
const error = ref('')
const deletingId = ref<number | null>(null)
const syncingId = ref<number | null>(null)

const showAdd = ref(false)
const adding = ref(false)
const addError = ref('')
const form = ref({
  name: '',
  tier: 'consumer' as 'consumer' | 'enterprise',
  api_key: '',
  max_concurrency: 5,
  member_plan: '旗舰版',
  member_expires_at: '',
})

const showEdit = ref(false)
const editing = ref(false)
const editError = ref('')
const editForm = ref({
  id: 0,
  name: '',
  api_key: '',
  max_concurrency: 5,
  member_plan: '',
  member_expires_at: '',
})

const showRenewal = ref(false)
const savingRenewal = ref(false)
const renewalTarget = ref<RunningHubAccount | null>(null)
const renewalForm = ref({
  member_plan: '旗舰版',
  points_purchased: 85000,
  cost_cny: 899,
  expired_loss_points: 0,
  expires_at: '',
  note: '',
})

const enabledCount = computed(() => accounts.value.filter((a) => a.enabled && !a.paused_reason).length)
const totalConcurrency = computed(() =>
  accounts.value.filter((a) => a.enabled && !a.paused_reason).reduce((s, a) => s + a.max_concurrency, 0),
)
const totalInFlight = computed(() => accounts.value.reduce((s, a) => s + a.in_flight, 0))
const totalPoolPoints = computed(() =>
  accounts.value.filter((a) => a.enabled).reduce((s, a) => s + (a.point_balance ?? 0), 0),
)
const totalSevenDayPoints = computed(() => accounts.value.reduce((s, a) => s + (a.seven_day_points ?? 0), 0))

const toRFC3339OrNull = (dateStr: string): string | null =>
  dateStr ? new Date(`${dateStr}T23:59:59Z`).toISOString() : null

async function load() {
  loading.value = true
  error.value = ''
  try {
    const [accs, rens] = await Promise.all([listAccounts(), listAccountRenewals()])
    accounts.value = accs
    renewals.value = rens
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    loading.value = false
  }
}

async function handleSync(a: RunningHubAccount) {
  syncingId.value = a.id
  error.value = ''
  try {
    await syncAccount(a.id)
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    syncingId.value = null
  }
}

async function handleResumePaused(a: RunningHubAccount) {
  error.value = ''
  try {
    await updateAccount(a.id, { paused_reason: '' })
    await load()
  } catch (e) {
    error.value = errMsg(e)
  }
}

async function handleAdd() {
  adding.value = true
  addError.value = ''
  try {
    await addAccount({
      name: form.value.name,
      tier: form.value.tier,
      api_key: form.value.api_key,
      max_concurrency: form.value.max_concurrency,
      member_plan: form.value.member_plan,
      member_expires_at: toRFC3339OrNull(form.value.member_expires_at),
    })
    showAdd.value = false
    form.value = { name: '', tier: 'consumer', api_key: '', max_concurrency: 5, member_plan: '旗舰版', member_expires_at: '' }
    await load()
  } catch (e) {
    addError.value = errMsg(e)
  } finally {
    adding.value = false
  }
}

async function handleDelete(a: RunningHubAccount) {
  if (!confirm(`确定停用账号「${a.name}」？`)) return
  deletingId.value = a.id
  error.value = ''
  try {
    await deleteAccount(a.id)
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    deletingId.value = null
  }
}

async function handleEnable(a: RunningHubAccount) {
  deletingId.value = a.id
  error.value = ''
  try {
    await updateAccount(a.id, { enabled: true, paused_reason: '' })
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    deletingId.value = null
  }
}

function openEdit(a: RunningHubAccount) {
  editForm.value = {
    id: a.id,
    name: a.name,
    api_key: '',
    max_concurrency: a.max_concurrency,
    member_plan: a.member_plan || '',
    member_expires_at: a.member_expires_at ? a.member_expires_at.slice(0, 10) : '',
  }
  editError.value = ''
  showEdit.value = true
}

async function handleEdit() {
  editing.value = true
  editError.value = ''
  try {
    await updateAccount(editForm.value.id, {
      name: editForm.value.name,
      max_concurrency: editForm.value.max_concurrency,
      member_plan: editForm.value.member_plan,
      member_expires_at: toRFC3339OrNull(editForm.value.member_expires_at),
      ...(editForm.value.api_key ? { api_key: editForm.value.api_key } : {}),
    })
    showEdit.value = false
    await load()
  } catch (e) {
    editError.value = errMsg(e)
  } finally {
    editing.value = false
  }
}

function openRenewal(a: RunningHubAccount) {
  renewalTarget.value = a
  const nextMonth = new Date(Date.now() + 31 * 86400 * 1000).toISOString().slice(0, 10)
  renewalForm.value = {
    member_plan: a.member_plan || '旗舰版',
    points_purchased: 85000,
    cost_cny: 899,
    expired_loss_points: 0,
    expires_at: nextMonth,
    note: '',
  }
  showRenewal.value = true
}

async function submitRenewal() {
  if (!renewalTarget.value) return
  savingRenewal.value = true
  error.value = ''
  try {
    await addAccountRenewal(renewalTarget.value.id, {
      member_plan: renewalForm.value.member_plan,
      points_purchased: renewalForm.value.points_purchased,
      cost_cny: renewalForm.value.cost_cny,
      expired_loss_points: renewalForm.value.expired_loss_points,
      expires_at: toRFC3339OrNull(renewalForm.value.expires_at),
      note: renewalForm.value.note,
    })
    showRenewal.value = false
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    savingRenewal.value = false
  }
}

onMounted(load)
</script>
