<template>
  <div class="space-y-4">
    <div class="flex flex-wrap items-center justify-between gap-3">
      <p class="text-sm text-gray-500 dark:text-gray-400">
        支持一键同步 RunningHub 官方全部分类 AI 应用，或输入 webappId 导入并细调表单后上架。
      </p>
      <div class="flex flex-wrap items-center gap-2">
        <button type="button" class="btn btn-secondary shrink-0" :disabled="checkingDrift" @click="handleCheckDrift">
          {{ checkingDrift ? '检测中…' : '检测节点漂移' }}
        </button>
        <button type="button" class="btn btn-secondary shrink-0" @click="showSyncOfficial = true">
          同步官方应用
        </button>
        <button type="button" class="btn btn-primary shrink-0" @click="showAdd = true">
          <Icon name="plus" size="md" class="mr-2" />
          导入 AI 应用
        </button>
      </div>
    </div>

    <div v-if="categoryOptions.length > 1" class="flex flex-wrap items-center gap-1.5">
      <button
        v-for="cat in categoryOptions"
        :key="cat.key"
        type="button"
        class="rounded-full px-3 py-1 text-xs font-medium transition-colors"
        :class="
          selectedCategory === cat.key
            ? 'bg-gray-900 text-white dark:bg-white dark:text-gray-900'
            : 'bg-gray-100 text-gray-600 hover:bg-gray-200 dark:bg-dark-700 dark:text-gray-300'
        "
        @click="selectedCategory = cat.key"
      >
        {{ cat.label }} ({{ cat.count }})
      </button>
    </div>

    <p v-if="driftNotice" class="rounded-md bg-blue-50 px-4 py-2 text-xs text-blue-700 dark:bg-blue-900/20 dark:text-blue-300">
      {{ driftNotice }}
    </p>

    <div class="overflow-hidden rounded-lg border border-gray-200 bg-white shadow-sm dark:border-dark-600 dark:bg-dark-800">
      <div v-if="loading && !workflows.length" class="p-10 text-center text-sm text-gray-500">加载中…</div>
      <div v-else-if="!workflows.length" class="p-10 text-center text-sm text-gray-500">还没有导入任何 AI 应用。</div>
      <div v-else class="overflow-x-auto">
        <table class="w-full min-w-[820px] text-left text-sm">
          <thead class="border-b border-gray-200 bg-gray-50 text-xs uppercase text-gray-500 dark:border-dark-600 dark:bg-dark-900/40 dark:text-gray-400">
            <tr>
              <th class="px-5 py-3 font-medium">应用名称</th>
              <th class="px-4 py-3 font-medium">webappId</th>
              <th class="px-4 py-3 font-medium">分类 / 机型</th>
              <th class="px-4 py-3 font-medium">预估 / 统计</th>
              <th class="px-4 py-3 font-medium">开放字段</th>
              <th class="px-4 py-3 font-medium">状态</th>
              <th class="px-4 py-3 font-medium">上架</th>
              <th class="px-5 py-3 text-right font-medium">操作</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
            <tr v-for="w in filteredWorkflows" :key="w.id" class="hover:bg-gray-50/60 dark:hover:bg-dark-700/30">
              <td class="px-5 py-4">
                <div class="font-medium text-gray-900 dark:text-white">{{ w.name }}</div>
                <div v-if="w.description" class="max-w-[240px] truncate text-xs text-gray-400">{{ w.description }}</div>
              </td>
              <td class="px-4 py-4 font-mono text-xs text-gray-600 dark:text-gray-300">{{ w.webapp_id }}</td>
              <td class="px-4 py-4 text-xs text-gray-600 dark:text-gray-300">
                <div>{{ categoryLabel(w.category) }}</div>
                <div class="text-gray-400">{{ w.instance_type || 'standard' }}</div>
              </td>
              <td class="px-4 py-4 tabular-nums text-xs text-gray-700 dark:text-gray-300">
                <div class="font-medium">{{ w.estimated_rh }} 积分 (×{{ w.hold_factor || 1.3 }})</div>
                <div v-if="w.stats?.sampleCount" class="text-gray-400">
                  P50 {{ w.stats.pointsP50 }}点 / {{ w.stats.costTimeP50 }}s
                </div>
              </td>
              <td class="px-4 py-4 tabular-nums text-xs text-gray-700 dark:text-gray-300">
                {{ w.form_schema?.fields?.length ?? 0 }} / {{ w.node_info_list?.length ?? 0 }} 节点
              </td>
              <td class="px-4 py-4">
                <span class="inline-flex rounded px-2 py-0.5 text-xs font-medium" :class="statusClass(w.status)">
                  {{ statusText(w.status) }}
                </span>
              </td>
              <td class="px-4 py-4">
                <button
                  type="button"
                  role="switch"
                  :aria-checked="w.enabled"
                  :aria-label="`${w.name} 客户端可见`"
                  class="relative inline-flex h-5 w-9 items-center rounded-full transition-colors"
                  :class="w.enabled ? 'bg-green-500' : 'bg-gray-300 dark:bg-dark-600'"
                  :disabled="busyId === w.id || w.status === 'broken'"
                  @click="toggle(w)"
                >
                  <span class="inline-block h-4 w-4 transform rounded-full bg-white transition" :class="w.enabled ? 'translate-x-4' : 'translate-x-0.5'" />
                </button>
              </td>
              <td class="space-x-1 px-5 py-4 text-right">
                <button type="button" class="rounded px-2 py-1 text-xs text-gray-600 hover:bg-gray-50 dark:text-gray-400 dark:hover:bg-dark-700" @click="openPreview(w)">
                  预览
                </button>
                <button type="button" class="rounded px-2 py-1 text-xs text-primary-600 hover:bg-primary-50 dark:hover:bg-primary-900/20" @click="openEdit(w)">
                  配置表单
                </button>
                <button type="button" class="rounded px-2 py-1 text-xs text-red-600 hover:bg-red-50 dark:hover:bg-red-900/20" :disabled="busyId === w.id" @click="remove(w)">
                  删除
                </button>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <p v-if="error" class="rounded-md bg-red-50 px-4 py-3 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300" role="alert">
      {{ error }}
    </p>

    <!-- 导入对话框 -->
    <div v-if="showAdd" class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="showAdd = false">
      <form class="w-full max-w-md rounded-xl bg-white p-6 shadow-2xl dark:bg-dark-800" @submit.prevent="handleAdd">
        <h2 class="mb-5 text-base font-semibold text-gray-900 dark:text-white">导入 RunningHub AI 应用</h2>
        <div class="space-y-4">
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            webappId
            <input v-model.trim="addForm.webapp_id" required class="input mt-1 font-mono text-sm" placeholder="例如 2006270540499128322" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            显示名称（留空自动读取官方名称）
            <input v-model="addForm.name" class="input mt-1" placeholder="自动读取" />
          </label>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              分类标签
              <input v-model="addForm.category" class="input mt-1" placeholder="如：数字人" />
            </label>
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              机型 instanceType
              <input v-model.trim="addForm.instance_type" class="input mt-1" placeholder="自动识别（如 plus）" />
            </label>
          </div>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              预估积分（可选）
              <input v-model.number="addForm.estimated_rh" type="number" min="1" step="any" class="input mt-1" placeholder="自动推算" />
            </label>
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              访问密码（可选）
              <input v-model="addForm.access_password" type="password" class="input mt-1 font-mono text-xs" placeholder="加密存储" />
            </label>
          </div>
        </div>
        <p class="mt-3 text-xs text-gray-400">
          导入后处于「草稿 (draft)」状态，会自动按节点类型生成草稿表单与固定节点，确认无误后开启上架即可。
        </p>
        <p v-if="addError" class="mt-3 text-sm text-red-600 dark:text-red-400" role="alert">{{ addError }}</p>
        <div class="mt-6 flex justify-end gap-3">
          <button type="button" class="btn btn-secondary" @click="showAdd = false">取消</button>
          <button type="submit" class="btn btn-primary" :disabled="adding">{{ adding ? '导入中…' : '导入生成草稿' }}</button>
        </div>
      </form>
    </div>

    <!-- 同步官方 AI 应用对话框 -->
    <div v-if="showSyncOfficial" class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="showSyncOfficial = false">
      <form class="w-full max-w-md rounded-xl bg-white p-6 shadow-2xl dark:bg-dark-800" @submit.prevent="handleSyncOfficial">
        <h2 class="mb-4 text-base font-semibold text-gray-900 dark:text-white">拉取 RunningHub 官方 AI 应用</h2>
        <div class="space-y-4">
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            拉取分类范围
            <select v-model="syncForm.category" class="input mt-1 text-sm">
              <option value="all">官方精选 + 全部分类（推荐）</option>
              <option value="featured">仅官方精选与推荐工具</option>
              <option v-for="c in officialCategories" :key="c.id" :value="c.id">
                {{ c.name }}
              </option>
            </select>
          </label>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              单次最多同步数量
              <input v-model.number="syncForm.limit" type="number" min="5" max="200" class="input mt-1 text-sm" />
            </label>
            <label class="block text-sm text-gray-700 dark:text-gray-300">
              每分类拉取数
              <input v-model.number="syncForm.per_category" type="number" min="1" max="30" class="input mt-1 text-sm" />
            </label>
          </div>
          <label class="flex items-center gap-2 text-sm text-gray-700 dark:text-gray-300">
            <input v-model="syncForm.auto_enable" type="checkbox" class="rounded" />
            同步后自动上架（自动映射官方分类与输入表单）
          </label>
        </div>
        <p v-if="syncError" class="mt-3 text-sm text-red-600 dark:text-red-400" role="alert">{{ syncError }}</p>
        <div class="mt-6 flex justify-end gap-3">
          <button type="button" class="btn btn-secondary" :disabled="syncingOfficial" @click="showSyncOfficial = false">取消</button>
          <button type="submit" class="btn btn-primary" :disabled="syncingOfficial">
            {{ syncingOfficial ? '正在拉取官方应用…' : '立即拉取' }}
          </button>
        </div>
      </form>
    </div>

    <RunningHubWorkflowEditor v-if="editing" :workflow="editing" :readonly="editMode === 'preview'" @close="editing = null" @saved="onSaved" />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import Icon from '@/components/icons/Icon.vue'
import {
  checkWorkflowDrift,
  createWorkflow,
  deleteWorkflow,
  listOfficialCategories,
  listWorkflows,
  syncOfficialWorkflows,
  updateWorkflow,
  type RunningHubOfficialCategory,
  type RunningHubWorkflow,
  type RunningHubWorkflowStatus,
} from '@/api/admin/runninghub'
import RunningHubWorkflowEditor from './RunningHubWorkflowEditor.vue'
import { errMsg } from './errors'

const workflows = ref<RunningHubWorkflow[]>([])
const officialCategories = ref<RunningHubOfficialCategory[]>([])
const selectedCategory = ref('all')
const loading = ref(false)
const checkingDrift = ref(false)
const driftNotice = ref('')
const error = ref('')
const busyId = ref<number | null>(null)
const editing = ref<RunningHubWorkflow | null>(null)
const editMode = ref<'preview' | 'edit'>('preview')

const showAdd = ref(false)
const adding = ref(false)
const addError = ref('')

const showSyncOfficial = ref(false)
const syncingOfficial = ref(false)
const syncError = ref('')
const syncForm = ref({
  category: 'all',
  limit: 80,
  per_category: 4,
  auto_enable: true,
})
const optionalNumber = (v: string | number | undefined): number | undefined =>
  typeof v === 'number' && isFinite(v) && v > 0 ? v : undefined

const emptyAdd = () => ({
  webapp_id: '',
  name: '',
  category: '',
  estimated_rh: '' as string | number,
  instance_type: '',
  access_password: '',
})
const addForm = ref(emptyAdd())

function categoryLabel(cat?: string | null) {
  const c = (cat || '').trim().toLowerCase()
  if (!c) return '未分类'
  if (c === 'digital-human' || c === 'digital_human' || c === 'avatar') return '数字人'
  if (c === 'video') return '视频生成'
  if (c === 'image') return '图像生成'
  if (c === 'audio' || c === 'voice') return '语音音频'
  if (c === 'portrait') return '人像生成'
  return cat!
}

function statusText(st: RunningHubWorkflowStatus) {
  switch (st) {
    case 'enabled': return '已上架'
    case 'disabled': return '已下架'
    case 'broken': return '节点漂移'
    default: return '草稿'
  }
}

function statusClass(st: RunningHubWorkflowStatus) {
  switch (st) {
    case 'enabled': return 'bg-green-100 text-green-700 dark:bg-green-900/30 dark:text-green-300'
    case 'broken': return 'bg-red-100 text-red-700 dark:bg-red-900/30 dark:text-red-300'
    case 'disabled': return 'bg-gray-100 text-gray-600 dark:bg-dark-700 dark:text-gray-300'
    default: return 'bg-amber-100 text-amber-700 dark:bg-amber-900/30 dark:text-amber-300'
  }
}

const categoryOptions = computed(() => {
  const counts = new Map<string, number>()
  for (const w of workflows.value) {
    const label = categoryLabel(w.category)
    counts.set(label, (counts.get(label) ?? 0) + 1)
  }
  const list = [{ key: 'all', label: '全部', count: workflows.value.length }]
  for (const [label, count] of counts.entries()) {
    list.push({ key: label, label, count })
  }
  return list
})

const filteredWorkflows = computed(() => {
  if (selectedCategory.value === 'all') return workflows.value
  return workflows.value.filter((w) => categoryLabel(w.category) === selectedCategory.value)
})

async function load() {
  loading.value = true
  error.value = ''
  try {
    const [wfs, cats] = await Promise.all([
      listWorkflows(),
      listOfficialCategories().catch(() => []),
    ])
    workflows.value = wfs
    officialCategories.value = cats
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    loading.value = false
  }
}

async function handleSyncOfficial() {
  syncingOfficial.value = true
  syncError.value = ''
  try {
    const res = await syncOfficialWorkflows(syncForm.value)
    showSyncOfficial.value = false
    driftNotice.value = `已从 RunningHub 官方同步 ${res.synced_count} 个应用（新增 ${res.created_count}，更新 ${res.updated_count}）。`
    await load()
  } catch (e) {
    syncError.value = errMsg(e)
  } finally {
    syncingOfficial.value = false
  }
}

async function handleCheckDrift() {
  checkingDrift.value = true
  driftNotice.value = ''
  error.value = ''
  try {
    const res = await checkWorkflowDrift()
    driftNotice.value = res.broken_count > 0
      ? `检测到 ${res.broken_count} 个应用节点发生变化，已自动转为 broken 下架保护状态。`
      : '全部已上架应用的节点签名与上游一致，无漂移。'
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    checkingDrift.value = false
  }
}

async function handleAdd() {
  adding.value = true
  addError.value = ''
  try {
    const { estimated_rh, access_password, ...rest } = addForm.value
    const est = optionalNumber(estimated_rh)
    const created = await createWorkflow({
      ...rest,
      ...(est ? { estimated_rh: est } : {}),
      ...(access_password.trim() ? { access_password: access_password.trim() } : {}),
    })
    showAdd.value = false
    addForm.value = emptyAdd()
    await load()
    openEdit(created)
  } catch (e) {
    addError.value = errMsg(e)
  } finally {
    adding.value = false
  }
}

async function toggle(w: RunningHubWorkflow) {
  busyId.value = w.id
  error.value = ''
  try {
    const nextEnabled = !w.enabled
    const updated = await updateWorkflow(w.id, {
      enabled: nextEnabled,
      status: nextEnabled ? 'enabled' : 'disabled',
    })
    Object.assign(w, updated)
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    busyId.value = null
  }
}

async function remove(w: RunningHubWorkflow) {
  if (!confirm(`确定删除工作流「${w.name}」？客户端将无法再提交该应用。`)) return
  busyId.value = w.id
  error.value = ''
  try {
    await deleteWorkflow(w.id)
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    busyId.value = null
  }
}

function openPreview(w: RunningHubWorkflow) {
  editing.value = w
  editMode.value = 'preview'
}

function openEdit(w: RunningHubWorkflow) {
  editing.value = w
  editMode.value = 'edit'
}

function onSaved(w: RunningHubWorkflow) {
  const i = workflows.value.findIndex((x) => x.id === w.id)
  if (i >= 0) workflows.value[i] = w
  editing.value = null
}

onMounted(load)
</script>
