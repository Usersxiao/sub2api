<template>
  <div class="space-y-4">
    <form class="flex flex-wrap items-end gap-3 rounded-lg border border-gray-200 bg-white p-4 dark:border-dark-600 dark:bg-dark-800" @submit.prevent="load(1)">
      <label class="block text-xs text-gray-600 dark:text-gray-300">
        用户 ID
        <input v-model.number="filters.user_id" type="number" min="1" class="input mt-1 w-32" placeholder="全部" />
      </label>
      <label class="block text-xs text-gray-600 dark:text-gray-300">
        应用 ID
        <input v-model.trim="filters.app_id" class="input mt-1 w-48 font-mono text-xs" placeholder="webappId" />
      </label>
      <label class="block text-xs text-gray-600 dark:text-gray-300">
        状态
        <select v-model="filters.status" class="input mt-1 w-36">
          <option value="">全部状态</option>
          <option value="waiting">排队中 (waiting)</option>
          <option value="running">运行中 (running)</option>
          <option value="succeeded">成功 (succeeded)</option>
          <option value="failed">失败 (failed)</option>
          <option value="cancelled">已取消 (cancelled)</option>
        </select>
      </label>
      <button type="submit" class="btn btn-primary btn-sm" :disabled="loading">筛选</button>
      <button type="button" class="btn btn-secondary btn-sm" @click="reset">重置</button>
    </form>

    <div class="overflow-hidden rounded-lg border border-gray-200 bg-white shadow-sm dark:border-dark-600 dark:bg-dark-800">
      <div class="overflow-x-auto">
        <table class="w-full min-w-[860px] text-left text-xs">
          <thead class="border-b border-gray-200 bg-gray-50 uppercase text-gray-500 dark:border-dark-600 dark:bg-dark-900/40">
            <tr>
              <th class="px-4 py-3">任务 ID</th>
              <th class="px-3 py-3">用户</th>
              <th class="px-3 py-3">应用</th>
              <th class="px-3 py-3">状态 / 阶段</th>
              <th class="px-3 py-3">冻结 / 实收积分</th>
              <th class="px-3 py-3">上游积分 / 账号</th>
              <th class="px-3 py-3">创建时间</th>
              <th class="px-4 py-3 text-right">操作</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
            <tr v-for="t in tasks" :key="t.id" class="hover:bg-gray-50/60 dark:hover:bg-dark-700/30">
              <td class="px-4 py-3 font-mono text-[11px]">{{ t.id }}</td>
              <td class="px-3 py-3">#{{ t.user_id }}</td>
              <td class="px-3 py-3">
                <div class="font-medium text-gray-900 dark:text-white">{{ t.workflow_name || t.app_id }}</div>
                <div class="font-mono text-[11px] text-gray-400">{{ t.app_id }}</div>
              </td>
              <td class="px-3 py-3">
                <span class="rounded px-1.5 py-0.5 font-medium" :class="taskStatusClass(t.status)">{{ t.status }}</span>
                <span class="ml-1 text-gray-400">{{ t.stage }}</span>
                <div v-if="t.error" class="mt-0.5 max-w-[220px] truncate text-rose-600" :title="t.error">{{ t.error }}</div>
                <div v-if="t.failure_reason" class="mt-0.5 max-w-[220px] truncate text-gray-500" :title="t.failure_reason">上游原因：{{ t.failure_reason }}</div>
                <div v-if="t.mirror_pending" class="mt-0.5 text-amber-600" title="结果暂由 RunningHub 链接提供，后台正在补存到对象存储">结果补存中</div>
              </td>
              <td class="px-3 py-3 tabular-nums">
                <div>实收：<b>{{ t.actual_rh ?? '-' }}</b></div>
                <div class="text-gray-400">冻结：{{ t.reserved_rh }}</div>
              </td>
              <td class="px-3 py-3 tabular-nums">
                <div>上游：{{ t.upstream_points ?? '-' }}</div>
                <div class="text-gray-400">{{ t.account_name || (t.account_id ? `#${t.account_id}` : '-') }}</div>
              </td>
              <td class="px-3 py-3 text-gray-500">{{ t.created_at }}</td>
              <td class="px-4 py-3 text-right">
                <button
                  v-if="(t.actual_rh ?? 0) > 0"
                  type="button"
                  class="rounded px-2 py-1 text-rose-600 hover:bg-rose-50 dark:hover:bg-rose-900/20"
                  @click="handleRefund(t)"
                >
                  手动退分
                </button>
              </td>
            </tr>
            <tr v-if="!tasks.length && !loading">
              <td colspan="8" class="p-8 text-center text-gray-400">暂无任务记录</td>
            </tr>
          </tbody>
        </table>
      </div>
      <div class="flex items-center justify-between border-t border-gray-100 px-4 py-2 text-xs text-gray-500 dark:border-dark-600">
        <span>共 {{ total }} 条任务</span>
        <div class="flex items-center gap-2">
          <button type="button" class="btn btn-secondary btn-sm" :disabled="page <= 1" @click="load(page - 1)">上一页</button>
          <span>第 {{ page }} 页</span>
          <button type="button" class="btn btn-secondary btn-sm" :disabled="page * 20 >= total" @click="load(page + 1)">下一页</button>
        </div>
      </div>
    </div>

    <p v-if="error" class="rounded-md bg-red-50 px-4 py-3 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300">{{ error }}</p>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { listAdminTasks, refundAdminTask, type RunningHubAdminTask } from '@/api/admin/runninghub'
import { errMsg } from './errors'

const tasks = ref<RunningHubAdminTask[]>([])
const total = ref(0)
const page = ref(1)
const loading = ref(false)
const error = ref('')
const filters = ref<{ user_id?: number; app_id: string; status: string }>({
  user_id: undefined,
  app_id: '',
  status: '',
})

function taskStatusClass(status: string) {
  if (status === 'succeeded') return 'bg-green-100 text-green-700 dark:bg-green-900/30 dark:text-green-300'
  if (status === 'failed') return 'bg-rose-100 text-rose-700 dark:bg-rose-900/30 dark:text-rose-300'
  if (status === 'running') return 'bg-blue-100 text-blue-700 dark:bg-blue-900/30 dark:text-blue-300'
  return 'bg-amber-100 text-amber-700 dark:bg-amber-900/30 dark:text-amber-300'
}

async function load(p = 1) {
  loading.value = true
  error.value = ''
  page.value = p
  try {
    const res = await listAdminTasks({
      user_id: filters.value.user_id || undefined,
      app_id: filters.value.app_id || undefined,
      status: filters.value.status || undefined,
      page: p,
      page_size: 20,
    })
    tasks.value = res.items
    total.value = res.total
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    loading.value = false
  }
}

function reset() {
  filters.value = { user_id: undefined, app_id: '', status: '' }
  void load(1)
}

async function handleRefund(t: RunningHubAdminTask) {
  const reason = prompt(`确认为任务 ${t.id} 退回 ${t.actual_rh} 积分？请输入退分原因：`, '生成结果异常人工退分')
  if (!reason) return
  try {
    await refundAdminTask(t.id, reason)
    await load(page.value)
  } catch (e) {
    error.value = errMsg(e)
  }
}

onMounted(() => load(1))
</script>
