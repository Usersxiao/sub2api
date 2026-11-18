<template>
  <div class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="$emit('close')">
    <form
      class="flex max-h-[92vh] w-full max-w-5xl flex-col rounded-xl bg-white shadow-2xl dark:bg-dark-800"
      aria-labelledby="rh-wf-title"
      @submit.prevent="!readonly && save()"
    >
      <div class="flex flex-wrap items-center justify-between gap-2 border-b border-gray-100 px-6 py-4 dark:border-dark-600">
        <div>
          <div class="flex items-center gap-2">
            <h2 id="rh-wf-title" class="text-base font-semibold text-gray-900 dark:text-white">{{ form.name }}</h2>
            <span class="rounded px-2 py-0.5 text-xs font-medium" :class="statusBadgeClass(form.status)">
              {{ statusLabel(form.status) }}
            </span>
          </div>
          <p class="font-mono text-xs text-gray-400">webappId: {{ workflow.webapp_id }}</p>
        </div>
        <div v-if="!readonly" class="flex flex-wrap items-center gap-2">
          <button type="button" class="btn btn-secondary btn-sm" :disabled="testingRun" @click="handleTestRun">
            {{ testingRun ? '试跑中…' : '试跑更新统计' }}
          </button>
          <button type="button" class="btn btn-secondary btn-sm" :disabled="refreshing" @click="refresh">
            <Icon name="refresh" size="sm" class="mr-1" :class="refreshing ? 'animate-spin' : ''" />
            重新拉取节点
          </button>
        </div>
      </div>

      <div class="flex-1 space-y-6 overflow-y-auto px-6 py-5">
        <!-- 基本与上架配置 -->
        <div class="grid gap-4 sm:grid-cols-3">
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            应用名称
            <input v-model="form.name" required class="input mt-1" :disabled="readonly" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            状态
            <select v-model="form.status" class="input mt-1" :disabled="readonly">
              <option value="draft">草稿 (draft)</option>
              <option value="enabled">已上架 (enabled)</option>
              <option value="disabled">已下架 (disabled)</option>
              <option value="broken">节点漂移失效 (broken)</option>
            </select>
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            分类标签
            <input v-model="form.category" class="input mt-1" :disabled="readonly" placeholder="如：数字人、人像、视频" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            预估消耗积分
            <input v-model.number="form.estimated_rh" type="number" min="1" step="any" required class="input mt-1" :disabled="readonly" />
            <span v-if="statsSummary" class="mt-1 block text-xs text-emerald-600 dark:text-emerald-400">
              {{ statsSummary }}
            </span>
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            冻结放大系数 hold_factor
            <input v-model.number="form.hold_factor" type="number" min="1" max="5" step="0.05" required class="input mt-1" :disabled="readonly" />
            <span class="mt-1 block text-xs text-gray-400">默认 1.3，按 P90 或预估放大冻结</span>
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            机型 instanceType
            <select v-model="form.instance_type" class="input mt-1" :disabled="readonly">
              <option value="">默认（Standard）</option>
              <option value="lite">Lite</option>
              <option value="standard">Standard</option>
              <option value="plus">Plus（48G 显存）</option>
              <option value="ultra">Ultra</option>
            </select>
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            排序（小的在前）
            <input v-model.number="form.sort_order" type="number" class="input mt-1" :disabled="readonly" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            授权分组 ID（留空公开）
            <input v-model="groupIdsText" class="input mt-1 font-mono text-xs" :disabled="readonly" placeholder="如 1,3" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            应用访问密码（加密存储）
            <input
              v-model="form.access_password"
              type="password"
              class="input mt-1 font-mono text-xs"
              :disabled="readonly"
              :placeholder="workflow.has_access_password ? '已配置，留空保持不变' : '无密码则留空'"
            />
          </label>
          <label class="block text-sm text-gray-700 sm:col-span-3 dark:text-gray-300">
            应用简介（客户端展示）
            <textarea v-model="form.description" rows="2" class="input mt-1" :disabled="readonly" />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            封面图 URL
            <input v-model.trim="form.cover_url" class="input mt-1 text-xs" :disabled="readonly" placeholder="https://..." />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            示例视频 URL
            <input v-model.trim="exampleMedia.previewVideoUrl" class="input mt-1 text-xs" :disabled="readonly" placeholder="https://..." />
          </label>
          <label class="block text-sm text-gray-700 dark:text-gray-300">
            最大输入音频秒数（长音频阈值）
            <input v-model.number="limits.maxAudioSeconds" type="number" min="0" class="input mt-1" :disabled="readonly" placeholder="如 60" />
          </label>
        </div>

        <p v-if="testRunMsg" class="rounded-md bg-emerald-50 px-3 py-2 text-xs text-emerald-700 dark:bg-emerald-900/20 dark:text-emerald-300">
          {{ testRunMsg }}
        </p>

        <!-- 可视化表单字段设计器 form_schema -->
        <div>
          <div class="mb-2 flex items-center justify-between">
            <div>
              <h3 class="text-sm font-semibold text-gray-900 dark:text-white">客户端开放表单字段（form_schema 白名单）</h3>
              <p class="text-xs text-gray-400">
                仅此处列出的字段对客户端可见并允许覆盖；未开放的节点自动作为固定节点由服务端填充。
              </p>
            </div>
            <button v-if="!readonly" type="button" class="btn btn-secondary btn-sm" @click="addFormField">
              + 添加字段
            </button>
          </div>

          <div class="divide-y divide-gray-100 rounded-lg border border-gray-200 dark:divide-dark-600 dark:border-dark-600">
            <div v-for="(f, idx) in schemaFields" :key="idx" class="space-y-2 p-3 text-xs">
              <div class="grid gap-2 sm:grid-cols-6">
                <label class="block">
                  <span class="text-gray-500">参数键 key</span>
                  <input v-model.trim="f.key" required class="input mt-0.5 font-mono text-xs" :disabled="readonly" placeholder="portrait" />
                </label>
                <label class="block">
                  <span class="text-gray-500">节点 nodeId</span>
                  <input v-model.trim="f.node" required class="input mt-0.5 font-mono text-xs" :disabled="readonly" placeholder="284" />
                </label>
                <label class="block">
                  <span class="text-gray-500">属性 fieldName</span>
                  <input v-model.trim="f.field" required class="input mt-0.5 font-mono text-xs" :disabled="readonly" placeholder="image" />
                </label>
                <label class="block">
                  <span class="text-gray-500">控件类型</span>
                  <select v-model="f.type" class="input mt-0.5 text-xs" :disabled="readonly">
                    <option value="image">图片上传 (image)</option>
                    <option value="audio">音频上传 (audio)</option>
                    <option value="video">视频上传 (video)</option>
                    <option value="text">文本输入 (text)</option>
                    <option value="number">数值输入 (number)</option>
                    <option value="select">下拉单选 (select)</option>
                  </select>
                </label>
                <label class="block">
                  <span class="text-gray-500">显示标题</span>
                  <input v-model="f.label" required class="input mt-0.5 text-xs" :disabled="readonly" />
                </label>
                <div class="flex items-end justify-between gap-2">
                  <label class="flex items-center gap-1.5 pb-2 text-gray-700 dark:text-gray-300">
                    <input v-model="f.required" type="checkbox" class="h-3.5 w-3.5 rounded" :disabled="readonly" />
                    必填
                  </label>
                  <button
                    v-if="!readonly"
                    type="button"
                    class="rounded px-2 py-1 text-red-600 hover:bg-red-50 dark:hover:bg-red-900/20"
                    @click="schemaFields.splice(idx, 1)"
                  >
                    移除
                  </button>
                </div>
              </div>
              <div class="grid gap-2 sm:grid-cols-4">
                <label class="block sm:col-span-2">
                  <span class="text-gray-500">填写说明</span>
                  <input v-model="f.description" class="input mt-0.5 text-xs" :disabled="readonly" placeholder="给用户的提示文案" />
                </label>
                <label class="block">
                  <span class="text-gray-500">默认值</span>
                  <input
                    :value="f.default == null ? '' : String(f.default)"
                    class="input mt-0.5 font-mono text-xs"
                    :disabled="readonly"
                    @input="!readonly && (f.default = ($event.target as HTMLInputElement).value)"
                  />
                </label>
                <label v-if="f.type === 'select'" class="block">
                  <span class="text-gray-500">下拉选项（值:标签，逗号分隔）</span>
                  <input
                    :value="formatOptionsText(f)"
                    class="input mt-0.5 font-mono text-xs"
                    :disabled="readonly"
                    placeholder="832:标清832p,1280:高清1280p"
                    @change="!readonly && parseOptionsText(f, ($event.target as HTMLInputElement).value)"
                  />
                </label>
                <div v-else-if="f.type === 'number'" class="grid grid-cols-3 gap-1">
                  <label class="block">
                    <span class="text-gray-500">最小</span>
                    <input v-model.number="f.min" type="number" step="any" class="input mt-0.5 text-xs" :disabled="readonly" />
                  </label>
                  <label class="block">
                    <span class="text-gray-500">最大</span>
                    <input v-model.number="f.max" type="number" step="any" class="input mt-0.5 text-xs" :disabled="readonly" />
                  </label>
                  <label class="block">
                    <span class="text-gray-500">步长</span>
                    <input v-model.number="f.step" type="number" step="any" class="input mt-0.5 text-xs" :disabled="readonly" />
                  </label>
                </div>
              </div>
            </div>
            <p v-if="!schemaFields.length" class="p-4 text-center text-xs text-gray-400">
              尚未开放任何表单字段，点击右上角「+ 添加字段」或「重新拉取节点」自动生成。
            </p>
          </div>
        </div>

        <!-- 原始节点默认参数（未在 form_schema 开放的将自动归入服务端固定节点） -->
        <div>
          <h3 class="mb-1 text-sm font-semibold text-gray-900 dark:text-white">工作流节点默认值（服务端底板与示例文件）</h3>
          <p class="mb-3 text-xs text-gray-400">
            未在上方开放给用户的节点将自动锁定为服务端固定节点（fixed_nodes），客户端无法覆盖。
          </p>
          <div class="divide-y divide-gray-100 rounded-lg border border-gray-200 dark:divide-dark-600 dark:border-dark-600">
            <div v-for="(n, i) in nodes" :key="`${n.nodeId}/${n.fieldName}`" class="grid gap-2 p-3 sm:grid-cols-[220px_1fr]">
              <div class="text-xs">
                <div class="flex items-center gap-1.5">
                  <p class="font-medium text-gray-800 dark:text-gray-200">{{ n.description || n.nodeName || n.fieldName }}</p>
                  <button
                    v-if="!readonly && !isNodeInSchema(n)"
                    type="button"
                    class="rounded bg-blue-50 px-1.5 py-0.5 text-[10px] text-blue-600 hover:bg-blue-100 dark:bg-blue-900/30 dark:text-blue-300"
                    @click="promoteNodeToField(n)"
                  >
                    + 开放给用户
                  </button>
                </div>
                <p class="font-mono text-gray-400">#{{ n.nodeId }} · {{ n.fieldName }}<span v-if="n.fieldType"> · {{ n.fieldType }}</span></p>
              </div>
              <div class="flex flex-col gap-2">
                <div class="flex items-center gap-2">
                  <input
                    :value="displayValue(n.fieldValue)"
                    class="input flex-1 font-mono text-xs"
                    :disabled="readonly"
                    @input="!readonly && (nodes[i].fieldValue = ($event.target as HTMLInputElement).value)"
                  />
                  <label
                    v-if="isFileField(n) && !readonly"
                    class="btn btn-secondary btn-sm cursor-pointer shrink-0"
                    :class="uploadingIdx === i ? 'pointer-events-none opacity-60' : ''"
                  >
                    <Icon name="upload" size="sm" class="mr-1" />
                    {{ uploadingIdx === i ? '上传中' : '替换' }}
                    <input type="file" class="sr-only" :accept="acceptFor(n)" @change="onFile(i, $event)" />
                  </label>
                </div>
                <template v-if="isFileField(n) && mediaPreviewUrl(n)">
                  <img
                    v-if="mediaTypeFor(n) === 'image'"
                    :key="mediaPreviewUrl(n) ?? undefined"
                    :src="mediaPreviewUrl(n)!"
                    :alt="`${n.description || n.fieldName} 预览`"
                    class="max-h-40 max-w-full rounded-md border border-gray-200 object-contain dark:border-dark-600"
                  />
                  <video
                    v-else-if="mediaTypeFor(n) === 'video'"
                    :key="mediaPreviewUrl(n) ?? undefined"
                    :src="mediaPreviewUrl(n)!"
                    controls
                    class="max-h-40 max-w-full rounded-md border border-gray-200 dark:border-dark-600"
                  />
                  <audio
                    v-else-if="mediaTypeFor(n) === 'audio'"
                    :key="mediaPreviewUrl(n) ?? undefined"
                    :src="mediaPreviewUrl(n)!"
                    controls
                    preload="metadata"
                    class="w-full"
                  />
                </template>
              </div>
            </div>
            <p v-if="!nodes.length" class="p-4 text-center text-xs text-gray-400">该应用没有可配置参数。</p>
          </div>
        </div>
      </div>

      <div class="flex items-center justify-between gap-3 border-t border-gray-100 px-6 py-4 dark:border-dark-600">
        <span class="text-xs text-gray-400">
          {{ form.status === 'enabled' ? '当前状态：对客户端可见' : '当前状态：客户端不可见（保存为 enabled 即可上架）' }}
        </span>
        <div class="flex items-center gap-3" :class="readonly ? 'ml-auto' : ''">
          <p v-if="error" class="text-sm text-red-600 dark:text-red-400" role="alert">{{ error }}</p>
          <button type="button" class="btn btn-secondary" @click="$emit('close')">{{ readonly ? '关闭' : '取消' }}</button>
          <button v-if="!readonly" type="submit" class="btn btn-primary" :disabled="saving">{{ saving ? '保存中…' : '保存配置' }}</button>
        </div>
      </div>
    </form>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, reactive, ref } from 'vue'
import Icon from '@/components/icons/Icon.vue'
import {
  getMediaFile,
  refreshWorkflow,
  testRunWorkflow,
  updateWorkflow,
  uploadMedia,
  type RHExampleMedia,
  type RHFixedNode,
  type RHFormField,
  type RHWorkflowLimits,
  type RHWorkflowStats,
  type RunningHubNode,
  type RunningHubWorkflow,
  type RunningHubWorkflowStatus,
} from '@/api/admin/runninghub'
import { errMsg } from './errors'

const props = defineProps<{ workflow: RunningHubWorkflow; readonly?: boolean }>()
const emit = defineEmits<{ close: []; saved: [w: RunningHubWorkflow] }>()

const clone = <T,>(v: T): T => JSON.parse(JSON.stringify(v))
const optionalNumber = (v: string | number | undefined): number | undefined =>
  typeof v === 'number' && isFinite(v) ? v : undefined

const form = ref({
  name: props.workflow.name,
  description: props.workflow.description || '',
  cover_url: props.workflow.cover_url || '',
  instance_type: props.workflow.instance_type || '',
  estimated_rh: props.workflow.estimated_rh,
  hold_factor: props.workflow.hold_factor || 1.3,
  sort_order: props.workflow.sort_order,
  status: (props.workflow.status || (props.workflow.enabled ? 'enabled' : 'draft')) as RunningHubWorkflowStatus,
  category: props.workflow.category || '',
  access_password: '',
})

const groupIdsText = ref((props.workflow.group_ids ?? []).join(','))
const limits = ref<RHWorkflowLimits>({ ...(props.workflow.limits ?? {}) })
const exampleMedia = ref<RHExampleMedia>({ ...(props.workflow.example_media ?? {}) })
const currentStats = ref<RHWorkflowStats>({ ...(props.workflow.stats ?? {}) })
const schemaFields = ref<RHFormField[]>(clone(props.workflow.form_schema?.fields ?? []))
const outputMeta = ref(clone(props.workflow.form_schema?.output ?? { kind: 'video', watermark: 'AI 生成' }))
const nodes = ref<RunningHubNode[]>(clone(props.workflow.node_info_list ?? []))

const saving = ref(false)
const refreshing = ref(false)
const testingRun = ref(false)
const testRunMsg = ref('')
const uploadingIdx = ref<number | null>(null)
const error = ref('')

const statsSummary = computed(() => {
  const s = currentStats.value
  if (!s || !s.sampleCount) return ''
  return `实测样本 ${s.sampleCount} 次 · P50 ${s.pointsP50 ?? '-'} 点 / P90 ${s.pointsP90 ?? '-'} 点 · P50 耗时 ${s.costTimeP50 ?? '-'}s`
})

function statusLabel(st: RunningHubWorkflowStatus) {
  switch (st) {
    case 'enabled': return '已上架'
    case 'disabled': return '已下架'
    case 'broken': return '节点漂移'
    default: return '草稿'
  }
}

function statusBadgeClass(st: RunningHubWorkflowStatus) {
  switch (st) {
    case 'enabled': return 'bg-green-100 text-green-700 dark:bg-green-900/30 dark:text-green-300'
    case 'broken': return 'bg-red-100 text-red-700 dark:bg-red-900/30 dark:text-red-300'
    case 'disabled': return 'bg-gray-100 text-gray-600 dark:bg-dark-700 dark:text-gray-300'
    default: return 'bg-amber-100 text-amber-700 dark:bg-amber-900/30 dark:text-amber-300'
  }
}

function addFormField() {
  schemaFields.value.push({
    key: `param_${schemaFields.value.length + 1}`,
    node: '',
    field: '',
    type: 'text',
    label: '新参数',
    required: false,
  })
}

function isNodeInSchema(n: RunningHubNode) {
  return schemaFields.value.some((f) => f.node === String(n.nodeId) && f.field === n.fieldName)
}

function promoteNodeToField(n: RunningHubNode) {
  if (isNodeInSchema(n)) return
  const mt = mediaTypeFor(n)
  const ft = String(n.fieldType ?? '').toUpperCase()
  const type: RHFormField['type'] = mt ?? (ft === 'INT' || ft === 'FLOAT' || ft === 'NUMBER' ? 'number' : 'text')
  schemaFields.value.push({
    key: `${n.fieldName}_${n.nodeId}`.replace(/[^a-zA-Z0-9_]/g, '_').toLowerCase(),
    node: String(n.nodeId),
    field: n.fieldName,
    type,
    label: n.description || n.nodeName || n.fieldName,
    required: Boolean(mt),
    default: mt ? undefined : n.fieldValue,
  })
}

function formatOptionsText(f: RHFormField): string {
  return (f.options ?? []).map((o) => `${o.value}:${o.label}`).join(',')
}

function parseOptionsText(f: RHFormField, raw: string) {
  f.options = raw
    .split(',')
    .map((part) => part.trim())
    .filter(Boolean)
    .map((part) => {
      const [v, ...rest] = part.split(':')
      const val = v.trim()
      const label = rest.join(':').trim() || val
      return { value: val, label }
    })
}

const fileTypes = ['IMAGE', 'AUDIO', 'VIDEO']

function mediaTypeFor(n: RunningHubNode): 'image' | 'video' | 'audio' | null {
  const ft = String(n.fieldType ?? '').toUpperCase()
  if (ft.includes('IMAGE')) return 'image'
  if (ft.includes('VIDEO')) return 'video'
  if (ft.includes('AUDIO')) return 'audio'
  return null
}

function isFileField(n: RunningHubNode) {
  if (fileTypes.some((t) => String(n.fieldType ?? '').toUpperCase().includes(t))) return true
  return typeof n.fieldValue === 'string' && n.fieldValue.startsWith('media:')
}

function kindFromFile(name: string, mimeType: string): 'image' | 'video' | 'audio' | undefined {
  const ext = name.split('.').pop()?.toLowerCase() ?? ''
  const mime = mimeType.toLowerCase()
  if (mime.startsWith('image/') || ['jpg', 'jpeg', 'png', 'webp', 'gif', 'bmp'].includes(ext)) return 'image'
  if (mime.startsWith('audio/') || ['mp3', 'wav', 'm4a', 'flac', 'ogg', 'aac', 'opus'].includes(ext)) return 'audio'
  if (mime.startsWith('video/') || ['mp4', 'mov', 'webm', 'mkv'].includes(ext)) return 'video'
  return undefined
}

const blobUrls = reactive<Record<string, string>>({})

function mediaPreviewUrl(n: RunningHubNode): string | null {
  const v = displayValue(n.fieldValue)
  if (!v || v === '{}') return null
  if (v.startsWith('media:')) {
    const id = v.slice('media:'.length)
    if (!(id in blobUrls)) queueMicrotask(() => loadMediaBlob(id))
    return blobUrls[id] || null
  }
  if (v.startsWith('http://') || v.startsWith('https://')) return v
  return `https://www.runninghub.cn/view?filename=${encodeURIComponent(v)}&subfolder=&type=input`
}

async function loadMediaBlob(id: string) {
  if (id in blobUrls) return
  blobUrls[id] = ''
  try {
    const blob = await getMediaFile(id)
    blobUrls[id] = URL.createObjectURL(blob)
  } catch (e) {
    error.value = errMsg(e)
  }
}

onBeforeUnmount(() => {
  Object.values(blobUrls).forEach((u) => u && URL.revokeObjectURL(u))
})

function acceptFor(n: RunningHubNode) {
  const t = mediaTypeFor(n) ?? 'image'
  return `${t}/*`
}

function displayValue(v: unknown) {
  return typeof v === 'string' ? v : JSON.stringify(v ?? '')
}

async function onFile(i: number, ev: Event) {
  const input = ev.target as HTMLInputElement
  const file = input.files?.[0]
  input.value = ''
  if (!file) return
  uploadingIdx.value = i
  error.value = ''
  try {
    const m = await uploadMedia(file)
    blobUrls[m.id] = URL.createObjectURL(file)
    const kind = kindFromFile(file.name, file.type) ?? (['image', 'audio', 'video'] as const).find((k) => m.file_type === k)
    nodes.value[i] = {
      ...nodes.value[i],
      fieldValue: m.ref,
      ...(kind ? { fieldType: kind.toUpperCase() } : {}),
    }
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    uploadingIdx.value = null
  }
}

async function refresh() {
  refreshing.value = true
  error.value = ''
  try {
    const w = await refreshWorkflow(props.workflow.id)
    nodes.value = clone(w.node_info_list ?? [])
    if (w.form_schema?.fields?.length) {
      schemaFields.value = clone(w.form_schema.fields)
    }
    form.value.status = w.status
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    refreshing.value = false
  }
}

async function handleTestRun() {
  testingRun.value = true
  error.value = ''
  testRunMsg.value = ''
  try {
    const res = await testRunWorkflow(props.workflow.id, {})
    currentStats.value = res.stats ?? currentStats.value
    testRunMsg.value = `试跑完成（状态 ${res.status}）：消耗 ${res.charged_points ?? 0} 积分，耗时 ${res.cost_seconds ?? 0}s`
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    testingRun.value = false
  }
}

async function save() {
  saving.value = true
  error.value = ''
  try {
    const openKeys = new Set(schemaFields.value.map((f) => `${f.node}\x00${f.field}`))
    const fixedNodes: RHFixedNode[] = nodes.value
      .filter((n) => !openKeys.has(`${n.nodeId}\x00${n.fieldName}`))
      .map((n) => ({
        nodeId: String(n.nodeId),
        fieldName: n.fieldName,
        fieldValue: n.fieldValue,
      }))

    const groupIds = groupIdsText.value
      .split(',')
      .map((s) => Number(s.trim()))
      .filter((n) => Number.isInteger(n) && n > 0)

    const { estimated_rh, hold_factor, sort_order, access_password, ...rest } = form.value
    const w = await updateWorkflow(props.workflow.id, {
      ...rest,
      enabled: rest.status === 'enabled',
      estimated_rh: optionalNumber(estimated_rh),
      hold_factor: optionalNumber(hold_factor),
      sort_order: optionalNumber(sort_order),
      node_info_list: nodes.value,
      form_schema: {
        version: 1,
        fields: schemaFields.value,
        output: outputMeta.value,
      },
      fixed_nodes: fixedNodes,
      limits: limits.value,
      example_media: {
        ...exampleMedia.value,
        coverUrl: rest.cover_url || exampleMedia.value.coverUrl,
      },
      group_ids: groupIds,
      ...(access_password.trim() ? { access_password: access_password.trim() } : {}),
    })
    emit('saved', w)
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    saving.value = false
  }
}
</script>
