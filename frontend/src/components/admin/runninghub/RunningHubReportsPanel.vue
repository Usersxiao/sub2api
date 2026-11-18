<template>
  <div class="space-y-5">
    <!-- 告警横幅 -->
    <div v-if="alerts.length" class="space-y-2">
      <div
        v-for="(a, idx) in alerts"
        :key="idx"
        class="flex items-start justify-between rounded-lg border px-4 py-3 text-xs"
        :class="a.severity === 'P1'
          ? 'border-red-300 bg-red-50 text-red-800 dark:border-red-800 dark:bg-red-900/20 dark:text-red-200'
          : 'border-amber-300 bg-amber-50 text-amber-800 dark:border-amber-800 dark:bg-amber-900/20 dark:text-amber-200'"
      >
        <div>
          <span class="mr-2 font-bold">[{{ a.severity }}] {{ a.title }}</span>
          <span>{{ a.detail }}</span>
        </div>
        <span class="font-mono opacity-75">{{ a.code }}</span>
      </div>
    </div>

    <!-- 实时运维与负债概览卡 -->
    <div class="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
      <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
        <p class="text-xs text-gray-500">用户未消耗有效积分（负债）</p>
        <p class="mt-1 text-xl font-bold text-amber-600">{{ (report?.user_unconsumed_points ?? 0).toLocaleString() }}</p>
        <p class="text-xs text-gray-400">号池剩余：{{ (report?.pool_remaining_points ?? 0).toLocaleString() }} 点</p>
      </div>
      <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
        <p class="text-xs text-gray-500">近 {{ days }} 天套餐收入 / 毛利</p>
        <p class="mt-1 text-xl font-bold text-emerald-600">¥{{ (report?.package_revenue_cny ?? 0).toFixed(2) }}</p>
        <p class="text-xs text-gray-400">估算毛利 ¥{{ (report?.gross_profit_cny ?? 0).toFixed(2) }}</p>
      </div>
      <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
        <p class="text-xs text-gray-500">当前队列 / 24h Webhook 到达率</p>
        <p class="mt-1 text-xl font-bold text-gray-900 dark:text-white">{{ metrics?.queue_length ?? 0 }} 排队</p>
        <p class="text-xs text-gray-400">Webhook {{ ((metrics?.webhook_arrival_rate_24h ?? 0) * 100).toFixed(1) }}%</p>
      </div>
      <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
        <p class="text-xs text-gray-500">换号重试指标（不写报错日志）</p>
        <p class="mt-1 text-xl font-bold text-gray-900 dark:text-white">
          605: {{ metrics?.upstream_605_count ?? 0 }} / 421: {{ metrics?.upstream_421_count ?? 0 }}
        </p>
        <p class="text-xs text-gray-400">24h 最终失败率 {{ ((metrics?.failure_rate_24h ?? 0) * 100).toFixed(1) }}%</p>
      </div>
    </div>

    <!-- 按应用统计 -->
    <div class="overflow-hidden rounded-lg border border-gray-200 bg-white dark:border-dark-600 dark:bg-dark-800">
      <div class="flex items-center justify-between border-b border-gray-100 px-4 py-3 dark:border-dark-600">
        <h4 class="text-sm font-semibold text-gray-900 dark:text-white">按应用调用与耗时统计（近 {{ days }} 天）</h4>
        <button type="button" class="btn btn-secondary btn-sm" :disabled="loading" @click="loadAll">刷新报表</button>
      </div>
      <div class="overflow-x-auto">
        <table class="w-full text-left text-xs">
          <thead class="bg-gray-50 text-gray-500 dark:bg-dark-900/40">
            <tr>
              <th class="px-4 py-2">应用</th>
              <th class="px-3 py-2">任务数</th>
              <th class="px-3 py-2">失败率</th>
              <th class="px-3 py-2">耗时 P50 / P90</th>
              <th class="px-3 py-2">消耗积分 P50 / P90</th>
              <th class="px-4 py-2">累计实收积分</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
            <tr v-for="app in report?.apps || []" :key="app.app_id">
              <td class="px-4 py-2 font-medium">{{ app.app_name || app.app_id }}</td>
              <td class="px-3 py-2 tabular-nums">{{ app.task_count }}</td>
              <td class="px-3 py-2 tabular-nums">{{ (app.failure_rate * 100).toFixed(1) }}%</td>
              <td class="px-3 py-2 tabular-nums">{{ app.cost_time_p50 }}s / {{ app.cost_time_p90 }}s</td>
              <td class="px-3 py-2 tabular-nums">{{ app.points_p50 }} / {{ app.points_p90 }}</td>
              <td class="px-4 py-2 tabular-nums font-medium text-emerald-600">{{ app.charged_points }}</td>
            </tr>
            <tr v-if="!(report?.apps && report.apps.length)">
              <td colspan="6" class="p-4 text-center text-gray-400">暂无应用统计数据</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- 每日上游积分对账 -->
    <div class="overflow-hidden rounded-lg border border-gray-200 bg-white dark:border-dark-600 dark:bg-dark-800">
      <div class="flex items-center justify-between border-b border-gray-100 px-4 py-3 dark:border-dark-600">
        <div>
          <h4 class="text-sm font-semibold text-gray-900 dark:text-white">账号池每日积分对账（误差 &gt; 1% 告警）</h4>
          <p class="text-xs text-gray-400">比对账号期初余量 + 续费 − 过期损耗 − 任务消耗之和 与 当前实际余量</p>
        </div>
        <button type="button" class="btn btn-primary btn-sm" :disabled="runningRec" @click="triggerReconcile">
          {{ runningRec ? '对账中…' : '立即执行对账' }}
        </button>
      </div>
      <div class="overflow-x-auto">
        <table class="w-full text-left text-xs">
          <thead class="bg-gray-50 text-gray-500 dark:bg-dark-900/40">
            <tr>
              <th class="px-4 py-2">日期</th>
              <th class="px-3 py-2">账号</th>
              <th class="px-3 py-2">期初 / 期末余量</th>
              <th class="px-3 py-2">任务消耗积分</th>
              <th class="px-3 py-2">差异积分</th>
              <th class="px-4 py-2">误差率</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
            <tr v-for="r in reconciliations" :key="r.id">
              <td class="px-4 py-2 font-mono">{{ r.day }}</td>
              <td class="px-3 py-2">{{ r.account_name || `#${r.account_id}` }}</td>
              <td class="px-3 py-2 tabular-nums">{{ r.start_balance ?? '-' }} → {{ r.end_balance ?? '-' }}</td>
              <td class="px-3 py-2 tabular-nums">{{ r.task_upstream_points }}</td>
              <td class="px-3 py-2 tabular-nums">{{ r.diff_points }}</td>
              <td class="px-4 py-2 tabular-nums">
                <span :class="r.alerted ? 'font-bold text-rose-600' : 'text-emerald-600'">
                  {{ (r.diff_ratio * 100).toFixed(2) }}%
                </span>
              </td>
            </tr>
            <tr v-if="!reconciliations.length">
              <td colspan="6" class="p-4 text-center text-gray-400">暂无对账记录</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <p v-if="error" class="rounded-md bg-red-50 px-4 py-3 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300">{{ error }}</p>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import {
  getBusinessReport,
  getMetrics,
  listAlerts,
  listReconciliations,
  runReconciliation,
  type RunningHubAccountReconciliation,
  type RunningHubAlert,
  type RunningHubBusinessReport,
  type RunningHubObservabilityMetrics,
} from '@/api/admin/runninghub'
import { errMsg } from './errors'

const days = ref(30)
const report = ref<RunningHubBusinessReport | null>(null)
const metrics = ref<RunningHubObservabilityMetrics | null>(null)
const alerts = ref<RunningHubAlert[]>([])
const reconciliations = ref<RunningHubAccountReconciliation[]>([])
const loading = ref(false)
const runningRec = ref(false)
const error = ref('')

async function loadAll() {
  loading.value = true
  error.value = ''
  try {
    const [rep, met, al, recs] = await Promise.all([
      getBusinessReport(days.value),
      getMetrics(),
      listAlerts(),
      listReconciliations(30),
    ])
    report.value = rep
    metrics.value = met
    alerts.value = al
    reconciliations.value = recs
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    loading.value = false
  }
}

async function triggerReconcile() {
  runningRec.value = true
  error.value = ''
  try {
    await runReconciliation()
    reconciliations.value = await listReconciliations(30)
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    runningRec.value = false
  }
}

onMounted(loadAll)
</script>
