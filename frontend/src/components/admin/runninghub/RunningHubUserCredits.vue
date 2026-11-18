<template>
  <div class="space-y-4">
    <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
      <form class="flex flex-wrap items-end gap-3" @submit.prevent="lookupUser">
        <label class="block text-sm text-gray-700 dark:text-gray-300">
          用户 ID
          <input v-model.number="userIdInput" type="number" min="1" required class="input mt-1 w-44" placeholder="输入用户 ID" />
        </label>
        <button type="submit" class="btn btn-primary" :disabled="loading">
          {{ loading ? '查询中…' : '查询积分与流水' }}
        </button>
      </form>
    </div>

    <template v-if="detail && activeUserId">
      <div class="grid gap-4 sm:grid-cols-3">
        <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
          <p class="text-xs text-gray-500">当前可用积分</p>
          <p class="mt-1 text-2xl font-bold text-emerald-600">{{ detail.rh_credits.toLocaleString() }}</p>
        </div>
        <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
          <p class="text-xs text-gray-500">7 天内即将到期</p>
          <p class="mt-1 text-2xl font-bold text-amber-600">{{ (detail.expiring_soon || 0).toLocaleString() }}</p>
        </div>
        <div class="rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800">
          <p class="text-xs text-gray-500">最早到期时间</p>
          <p class="mt-1 text-sm font-medium text-gray-900 dark:text-white">{{ detail.earliest_expires_at || '-' }}</p>
        </div>
      </div>

      <!-- 赠送 / 调整操作 -->
      <div class="grid gap-4 lg:grid-cols-2">
        <form class="rounded-lg border border-gray-200 bg-white p-4 space-y-3 dark:border-dark-600 dark:bg-dark-800" @submit.prevent="submitGrant">
          <h4 class="text-sm font-semibold text-gray-900 dark:text-white">赠送积分批次（生成独立到期批次）</h4>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-xs">
              赠送积分
              <input v-model.number="grantForm.amount" type="number" min="1" required class="input mt-1" />
            </label>
            <label class="block text-xs">
              有效天数
              <input v-model.number="grantForm.validityDays" type="number" min="1" max="365" required class="input mt-1" />
            </label>
          </div>
          <label class="block text-xs">
            备注说明
            <input v-model="grantForm.note" class="input mt-1" placeholder="如：活动体验赠送" />
          </label>
          <button type="submit" class="btn btn-primary btn-sm" :disabled="acting">确认赠送</button>
        </form>

        <form class="rounded-lg border border-gray-200 bg-white p-4 space-y-3 dark:border-dark-600 dark:bg-dark-800" @submit.prevent="submitAdjust">
          <h4 class="text-sm font-semibold text-gray-900 dark:text-white">手动增减积分（工单补偿 / 扣回）</h4>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-xs">
              增减分值（负数扣减）
              <input v-model.number="adjustForm.delta" type="number" step="any" required class="input mt-1" />
            </label>
            <label class="block text-xs">
              原因备注（必填）
              <input v-model.trim="adjustForm.note" required class="input mt-1" placeholder="工单号或原因" />
            </label>
          </div>
          <button type="submit" class="btn btn-secondary btn-sm" :disabled="acting">执行调整</button>
        </form>
      </div>

      <!-- 有效积分批次 -->
      <div class="overflow-hidden rounded-lg border border-gray-200 bg-white dark:border-dark-600 dark:bg-dark-800">
        <div class="border-b border-gray-100 px-4 py-3 text-sm font-semibold dark:border-dark-600">积分批次 (runninghub_credit_lots)</div>
        <div class="overflow-x-auto">
          <table class="w-full text-left text-xs">
            <thead class="bg-gray-50 text-gray-500 dark:bg-dark-900/40">
              <tr>
                <th class="px-4 py-2">批次 ID</th>
                <th class="px-3 py-2">来源</th>
                <th class="px-3 py-2">订单号</th>
                <th class="px-3 py-2">总额</th>
                <th class="px-3 py-2">剩余可用</th>
                <th class="px-3 py-2">冻结中</th>
                <th class="px-4 py-2">到期时间</th>
              </tr>
            </thead>
            <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
              <tr v-for="lot in detail.lots || []" :key="lot.id">
                <td class="px-4 py-2 font-mono">#{{ lot.id }}</td>
                <td class="px-3 py-2">{{ lot.source }}</td>
                <td class="px-3 py-2 font-mono text-gray-500">{{ lot.order_id || '-' }}</td>
                <td class="px-3 py-2 tabular-nums">{{ lot.points }}</td>
                <td class="px-3 py-2 tabular-nums font-medium text-emerald-600">{{ lot.remaining }}</td>
                <td class="px-3 py-2 tabular-nums text-amber-600">{{ lot.held }}</td>
                <td class="px-4 py-2 text-gray-500">{{ lot.expires_at }}</td>
              </tr>
              <tr v-if="!(detail.lots && detail.lots.length)">
                <td colspan="7" class="p-4 text-center text-gray-400">暂无有效批次</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- 积分流水 -->
      <div class="overflow-hidden rounded-lg border border-gray-200 bg-white dark:border-dark-600 dark:bg-dark-800">
        <div class="border-b border-gray-100 px-4 py-3 text-sm font-semibold dark:border-dark-600">积分流水 (runninghub_credit_ledger)</div>
        <div class="overflow-x-auto">
          <table class="w-full text-left text-xs">
            <thead class="bg-gray-50 text-gray-500 dark:bg-dark-900/40">
              <tr>
                <th class="px-4 py-2">时间</th>
                <th class="px-3 py-2">操作类型</th>
                <th class="px-3 py-2">变动积分</th>
                <th class="px-3 py-2">变动后可用</th>
                <th class="px-3 py-2">关联任务</th>
                <th class="px-4 py-2">备注</th>
              </tr>
            </thead>
            <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
              <tr v-for="item in ledger" :key="item.id">
                <td class="px-4 py-2 text-gray-500">{{ item.created_at }}</td>
                <td class="px-3 py-2 font-mono">{{ item.op }}</td>
                <td class="px-3 py-2 tabular-nums font-medium" :class="item.amount >= 0 ? 'text-emerald-600' : 'text-rose-600'">
                  {{ item.amount >= 0 ? `+${item.amount}` : item.amount }}
                </td>
                <td class="px-3 py-2 tabular-nums">{{ item.balance_after }}</td>
                <td class="px-3 py-2 font-mono text-gray-500">{{ item.task_id || '-' }}</td>
                <td class="px-4 py-2 text-gray-500">{{ item.note || '-' }}</td>
              </tr>
              <tr v-if="!ledger.length">
                <td colspan="6" class="p-4 text-center text-gray-400">暂无流水记录</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </template>

    <p v-if="error" class="rounded-md bg-red-50 px-4 py-3 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300">{{ error }}</p>
  </div>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import {
  adjustUserCredits,
  getUserCredits,
  grantRHCredits,
  listUserCreditLedger,
  type RunningHubCreditLedgerItem,
  type RunningHubUserCreditsDetail,
} from '@/api/admin/runninghub'
import { errMsg } from './errors'

const userIdInput = ref<number | undefined>(undefined)
const activeUserId = ref<number | null>(null)
const detail = ref<RunningHubUserCreditsDetail | null>(null)
const ledger = ref<RunningHubCreditLedgerItem[]>([])
const loading = ref(false)
const acting = ref(false)
const error = ref('')

const grantForm = ref({ amount: 500, validityDays: 31, note: '' })
const adjustForm = ref({ delta: 100, note: '' })

async function lookupUser() {
  if (!userIdInput.value || userIdInput.value <= 0) return
  loading.value = true
  error.value = ''
  activeUserId.value = userIdInput.value
  try {
    const [cred, led] = await Promise.all([
      getUserCredits(activeUserId.value),
      listUserCreditLedger(activeUserId.value, 1, 50),
    ])
    detail.value = cred
    ledger.value = led.items
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    loading.value = false
  }
}

async function submitGrant() {
  if (!activeUserId.value) return
  acting.value = true
  error.value = ''
  try {
    await grantRHCredits(activeUserId.value, grantForm.value.amount, grantForm.value.note, grantForm.value.validityDays)
    grantForm.value.note = ''
    await lookupUser()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    acting.value = false
  }
}

async function submitAdjust() {
  if (!activeUserId.value) return
  acting.value = true
  error.value = ''
  try {
    await adjustUserCredits(activeUserId.value, adjustForm.value.delta, adjustForm.value.note)
    adjustForm.value.note = ''
    await lookupUser()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    acting.value = false
  }
}
</script>
