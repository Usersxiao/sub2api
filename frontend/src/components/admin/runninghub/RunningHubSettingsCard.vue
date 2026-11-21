<template>
  <div class="rounded-lg border border-gray-200 bg-white p-5 dark:border-dark-600 dark:bg-dark-800">
    <div class="mb-4 flex flex-wrap items-center justify-between gap-3">
      <div>
        <h3 class="text-sm font-semibold text-gray-900 dark:text-white">全局开关、定价与限额设置</h3>
        <p class="text-xs text-gray-500 dark:text-gray-400">
          建议积分售价：¥{{ suggestedUnitPrice }} / 积分（1,000 积分建议 ¥{{ suggestedThousandPrice }}）
        </p>
      </div>
      <button type="button" class="btn btn-primary shrink-0" :disabled="saving || !dirty" @click="save">
        {{ saving ? '保存中…' : '保存设置' }}
      </button>
    </div>

    <div class="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
      <label class="flex items-start gap-3 text-sm text-gray-700 dark:text-gray-300">
        <input v-model="form.feature_enabled" type="checkbox" class="mt-0.5 h-4 w-4 rounded" />
        <span>
          启用 AI 应用商店总开关
          <span class="block text-xs text-gray-400">控制客户端 bootstrap.features.runninghub</span>
        </span>
      </label>

      <label class="flex items-start gap-3 text-sm text-gray-700 dark:text-gray-300">
        <input v-model="form.consumer_enabled" type="checkbox" class="mt-0.5 h-4 w-4 rounded" />
        <span>
          启用消费级会员账号
          <span class="block text-xs text-gray-400">按会员到期日最早优先调度，读取 chargedPoint</span>
        </span>
      </label>

      <label class="flex items-start gap-3 text-sm text-gray-700 dark:text-gray-300">
        <input v-model="form.enterprise_enabled" type="checkbox" class="mt-0.5 h-4 w-4 rounded" />
        <span>
          启用企业级账号
          <span class="block text-xs text-gray-400">消费级满并发或不足时自动溢出到企业级</span>
        </span>
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        灰度开放分组 ID（可选）
        <input
          v-model="featureGroupIdsText"
          type="text"
          class="input mt-1 font-mono text-xs"
          placeholder="留空对全部用户开放，如 1,2"
        />
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        上游积分成本（元/点）
        <input
          v-model.number="form.point_cost_cny"
          type="number"
          min="0.0001"
          step="0.0001"
          class="input mt-1"
        />
        <span class="mt-1 block text-xs text-gray-400">当前旗舰版约 0.010 元/点</span>
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        积分毛利加成（比例）
        <input
          v-model.number="form.point_markup"
          type="number"
          min="0"
          step="0.01"
          class="input mt-1"
        />
        <span class="mt-1 block text-xs text-gray-400">0.2 表示在成本基础上加 20%</span>
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        企业级 元→积分换算
        <input
          v-model.number="form.yuan_to_coin"
          type="number"
          min="0.000001"
          step="any"
          class="input mt-1"
        />
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        单账号低积分暂停阈值
        <input
          v-model.number="form.low_account_points_threshold"
          type="number"
          min="0"
          step="100"
          class="input mt-1"
        />
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        平台每日消耗上限（积分，0 不限）
        <input
          v-model.number="form.daily_platform_limit"
          type="number"
          min="0"
          step="1000"
          class="input mt-1"
        />
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        每用户每日消耗上限（积分，0 不限）
        <input
          v-model.number="form.default_user_daily_limit"
          type="number"
          min="0"
          step="100"
          class="input mt-1"
        />
      </label>

      <label class="block text-sm text-gray-700 sm:col-span-2 dark:text-gray-300">
        Webhook 回调公网根地址（可选）
        <input
          v-model.trim="form.webhook_base_url"
          type="url"
          class="input mt-1 font-mono text-xs"
          placeholder="例如 https://api.example.com（留空则仅用 60 秒轮询）"
        />
      </label>

      <label class="flex items-center gap-2 text-sm text-gray-700 sm:col-span-2 dark:text-gray-300">
        <input v-model="form.model_points_enabled" type="checkbox" class="h-4 w-4" />
        文本 / 图片模型按积分扣费（关闭时仍扣美元余额）
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        模型积分：每 1 元折合积分
        <input v-model.number="form.model_points_per_cny" type="number" min="1" step="1" class="input mt-1" />
        <span class="mt-1 block text-xs text-gray-400">80 表示 ¥0.0125 的模型消耗扣 1 积分</span>
      </label>

      <label class="block text-sm text-gray-700 dark:text-gray-300">
        模型计价汇率（1 美元 = ? 元）
        <input v-model.number="form.model_usd_to_cny" type="number" min="0.01" step="0.01" class="input mt-1" />
        <span class="mt-1 block text-xs text-gray-400">模型按美元计价，扣分 = 美元费用 × 汇率 × 每元积分</span>
      </label>
    </div>

    <p v-if="!form.consumer_enabled && !form.enterprise_enabled" class="mt-3 text-xs text-amber-600 dark:text-amber-400">
      两类账号都关闭时，所有任务提交都会被拒绝。
    </p>
    <p v-if="error" class="mt-3 text-sm text-red-600 dark:text-red-400" role="alert">{{ error }}</p>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { getSettings, updateSettings, type RunningHubSettings } from '@/api/admin/runninghub'
import { errMsg } from './errors'

const defaultSettings = (): RunningHubSettings => ({
  consumer_enabled: true,
  enterprise_enabled: false,
  yuan_to_coin: 100,
  point_cost_cny: 0.01,
  point_markup: 0.2,
  daily_platform_limit: 0,
  default_user_daily_limit: 0,
  low_account_points_threshold: 2000,
  feature_enabled: true,
  feature_group_ids: [],
  webhook_base_url: '',
  model_points_enabled: false,
  model_points_per_cny: 80,
  model_usd_to_cny: 7.2,
})

const saved = ref<RunningHubSettings>(defaultSettings())
const form = ref<RunningHubSettings>(defaultSettings())
const featureGroupIdsText = ref('')
const saving = ref(false)
const error = ref('')

const parsedFeatureGroupIds = computed(() =>
  featureGroupIdsText.value
    .split(',')
    .map((s) => Number(s.trim()))
    .filter((n) => Number.isInteger(n) && n > 0),
)

const suggestedUnitPrice = computed(() => {
  const unit = (Number(form.value.point_cost_cny) || 0.01) * (1 + (Number(form.value.point_markup) || 0))
  return unit.toFixed(4)
})

const suggestedThousandPrice = computed(() => {
  const unit = (Number(form.value.point_cost_cny) || 0.01) * (1 + (Number(form.value.point_markup) || 0))
  return (unit * 1000).toFixed(2)
})

const dirty = computed(() => {
  const payload = { ...form.value, feature_group_ids: parsedFeatureGroupIds.value }
  return JSON.stringify(payload) !== JSON.stringify(saved.value)
})

async function load() {
  try {
    const s = await getSettings()
    saved.value = { ...defaultSettings(), ...s, feature_group_ids: s.feature_group_ids ?? [] }
    form.value = { ...saved.value }
    featureGroupIdsText.value = (saved.value.feature_group_ids ?? []).join(',')
  } catch (e) {
    error.value = errMsg(e)
  }
}

async function save() {
  saving.value = true
  error.value = ''
  try {
    const payload: RunningHubSettings = {
      ...form.value,
      feature_group_ids: parsedFeatureGroupIds.value,
    }
    const updated = await updateSettings(payload)
    saved.value = { ...defaultSettings(), ...updated, feature_group_ids: updated.feature_group_ids ?? [] }
    form.value = { ...saved.value }
    featureGroupIdsText.value = (saved.value.feature_group_ids ?? []).join(',')
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    saving.value = false
  }
}

onMounted(load)
</script>
