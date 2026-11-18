<template>
  <div class="space-y-4">
    <div class="flex flex-wrap items-center justify-between gap-3">
      <p class="text-sm text-gray-500 dark:text-gray-400">
        管理按月有效的 RunningHub 积分包（默认 31 天有效期，复用平台现有支付渠道，订单类型 rh_points）。
      </p>
      <button type="button" class="btn btn-primary shrink-0" @click="openCreate">
        + 新增积分包
      </button>
    </div>

    <div class="overflow-hidden rounded-lg border border-gray-200 bg-white shadow-sm dark:border-dark-600 dark:bg-dark-800">
      <div v-if="loading && !packages.length" class="p-8 text-center text-sm text-gray-500">加载中…</div>
      <div v-else-if="!packages.length" class="p-8 text-center text-sm text-gray-500">暂无积分包。</div>
      <div v-else class="overflow-x-auto">
        <table class="w-full min-w-[720px] text-left text-sm">
          <thead class="border-b border-gray-200 bg-gray-50 text-xs uppercase text-gray-500 dark:border-dark-600 dark:bg-dark-900/40 dark:text-gray-400">
            <tr>
              <th class="px-5 py-3 font-medium">套餐名称</th>
              <th class="px-4 py-3 font-medium">积分明细</th>
              <th class="px-4 py-3 font-medium">售价</th>
              <th class="px-4 py-3 font-medium">有效期</th>
              <th class="px-4 py-3 font-medium">上架</th>
              <th class="px-4 py-3 font-medium">暂停售卖</th>
              <th class="px-5 py-3 text-right font-medium">操作</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-gray-100 dark:divide-dark-600">
            <tr v-for="p in packages" :key="p.id" class="hover:bg-gray-50/60 dark:hover:bg-dark-700/30">
              <td class="px-5 py-3">
                <div class="font-medium text-gray-900 dark:text-white">{{ p.name }}</div>
                <div v-if="p.description" class="text-xs text-gray-400">{{ p.description }}</div>
              </td>
              <td class="px-4 py-3 tabular-nums text-gray-700 dark:text-gray-300">
                <span class="font-semibold">{{ (p.points + p.bonus_points).toLocaleString() }}</span> 积分
                <span v-if="p.bonus_points > 0" class="ml-1 text-xs text-emerald-600">
                  (含赠 {{ p.bonus_points.toLocaleString() }})
                </span>
              </td>
              <td class="px-4 py-3 tabular-nums font-medium text-gray-900 dark:text-white">
                ¥{{ Number(p.price_cny).toFixed(2) }}
              </td>
              <td class="px-4 py-3 tabular-nums text-gray-600 dark:text-gray-400">{{ p.validity_days }} 天</td>
              <td class="px-4 py-3">
                <input
                  type="checkbox"
                  :checked="p.enabled"
                  class="h-4 w-4 rounded"
                  @change="quickPatch(p, { enabled: !p.enabled })"
                />
              </td>
              <td class="px-4 py-3">
                <input
                  type="checkbox"
                  :checked="p.sale_paused"
                  class="h-4 w-4 rounded"
                  @change="quickPatch(p, { sale_paused: !p.sale_paused })"
                />
              </td>
              <td class="space-x-2 px-5 py-3 text-right">
                <button type="button" class="text-xs text-primary-600 hover:underline" @click="openEdit(p)">编辑</button>
                <button type="button" class="text-xs text-red-600 hover:underline" @click="remove(p)">删除</button>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <p v-if="error" class="rounded-md bg-red-50 px-4 py-3 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300">{{ error }}</p>

    <div v-if="showDialog" class="fixed inset-0 z-50 flex items-center justify-center bg-gray-900/50 p-4" @click.self="showDialog = false">
      <form class="w-full max-w-md rounded-xl bg-white p-6 shadow-2xl dark:bg-dark-800" @submit.prevent="submitForm">
        <h3 class="mb-4 text-base font-semibold text-gray-900 dark:text-white">
          {{ editingId ? '编辑积分包' : '新增积分包' }}
        </h3>
        <div class="space-y-3">
          <label class="block text-sm">
            套餐名称
            <input v-model.trim="form.name" required class="input mt-1" placeholder="如：标准包" />
          </label>
          <label class="block text-sm">
            简介说明
            <input v-model="form.description" class="input mt-1" placeholder="可选" />
          </label>
          <div class="grid grid-cols-2 gap-3">
            <label class="block text-sm">
              基础积分
              <input v-model.number="form.points" type="number" min="1" required class="input mt-1" />
            </label>
            <label class="block text-sm">
              赠送积分
              <input v-model.number="form.bonus_points" type="number" min="0" required class="input mt-1" />
            </label>
          </div>
          <div class="grid grid-cols-3 gap-3">
            <label class="block text-sm">
              售价（元）
              <input v-model.number="form.price_cny" type="number" min="0.01" step="0.01" required class="input mt-1" />
            </label>
            <label class="block text-sm">
              有效天数
              <input v-model.number="form.validity_days" type="number" min="1" max="365" required class="input mt-1" />
            </label>
            <label class="block text-sm">
              排序
              <input v-model.number="form.sort_order" type="number" class="input mt-1" />
            </label>
          </div>
          <div class="flex items-center gap-6 pt-1 text-sm">
            <label class="flex items-center gap-2">
              <input v-model="form.enabled" type="checkbox" class="h-4 w-4 rounded" />
              上架启用
            </label>
            <label class="flex items-center gap-2">
              <input v-model="form.sale_paused" type="checkbox" class="h-4 w-4 rounded" />
              暂停售卖
            </label>
          </div>
        </div>
        <div class="mt-5 flex justify-end gap-3">
          <button type="button" class="btn btn-secondary" @click="showDialog = false">取消</button>
          <button type="submit" class="btn btn-primary" :disabled="saving">{{ saving ? '保存中…' : '保存' }}</button>
        </div>
      </form>
    </div>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import {
  createPointPackage,
  deletePointPackage,
  listPointPackages,
  updatePointPackage,
  type RunningHubPointPackage,
} from '@/api/admin/runninghub'
import { errMsg } from './errors'

const packages = ref<RunningHubPointPackage[]>([])
const loading = ref(false)
const saving = ref(false)
const error = ref('')
const showDialog = ref(false)
const editingId = ref<number | null>(null)

const emptyForm = () => ({
  name: '',
  description: '',
  points: 5000,
  bonus_points: 500,
  price_cny: 49,
  validity_days: 31,
  sort_order: 10,
  enabled: true,
  sale_paused: false,
})
const form = ref(emptyForm())

async function load() {
  loading.value = true
  error.value = ''
  try {
    packages.value = await listPointPackages()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    loading.value = false
  }
}

function openCreate() {
  editingId.value = null
  form.value = emptyForm()
  showDialog.value = true
}

function openEdit(p: RunningHubPointPackage) {
  editingId.value = p.id
  form.value = {
    name: p.name,
    description: p.description || '',
    points: p.points,
    bonus_points: p.bonus_points,
    price_cny: p.price_cny,
    validity_days: p.validity_days,
    sort_order: p.sort_order,
    enabled: p.enabled,
    sale_paused: p.sale_paused,
  }
  showDialog.value = true
}

async function submitForm() {
  saving.value = true
  error.value = ''
  try {
    if (editingId.value) {
      await updatePointPackage(editingId.value, form.value)
    } else {
      await createPointPackage(form.value)
    }
    showDialog.value = false
    await load()
  } catch (e) {
    error.value = errMsg(e)
  } finally {
    saving.value = false
  }
}

async function quickPatch(p: RunningHubPointPackage, patch: Partial<RunningHubPointPackage>) {
  try {
    const updated = await updatePointPackage(p.id, patch)
    Object.assign(p, updated)
  } catch (e) {
    error.value = errMsg(e)
    await load()
  }
}

async function remove(p: RunningHubPointPackage) {
  if (!confirm(`确定删除套餐「${p.name}」？`)) return
  try {
    await deletePointPackage(p.id)
    await load()
  } catch (e) {
    error.value = errMsg(e)
  }
}

onMounted(load)
</script>
