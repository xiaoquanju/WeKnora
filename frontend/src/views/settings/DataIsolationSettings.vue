<template>
  <div class="di-root">
    <div class="di-page-head">
      <h2>{{ $t('settings.dataIsolation.title') }}</h2>
      <p>{{ $t('settings.dataIsolation.pageDescription') }}</p>
    </div>

    <div v-if="loading" class="di-loading">
      <t-loading size="small" /><span>{{ $t('common.loading') }}</span>
    </div>

    <div v-else-if="!tenantId" class="di-muted">{{ $t('settings.dataIsolation.noTenant') }}</div>

    <template v-else>
      <div class="di-hero" :class="{ 'di-hero-on': configured }">
        <div class="di-tile">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true">
            <path d="M12 2.5 20 6v6c0 5-3.4 8.4-8 9.5-4.6-1.1-8-4.5-8-9.5V6z" />
            <path d="m9 12 2 2 4-4" />
          </svg>
        </div>
        <div class="di-hero-main">
          <div class="di-hero-line">
            <h3>{{ $t('settings.dataIsolation.heroTitle') }}</h3>
            <t-tag
              class="di-tag"
              :class="`di-tag-${statusTone}`"
              variant="light"
              size="small"
            >
              {{ statusText }}
            </t-tag>
          </div>
          <p>{{ $t('settings.dataIsolation.heroDescription') }}</p>
        </div>
        <t-button
          v-if="!configured && !showForm"
          class="di-btn di-btn-primary"
          @click="startConfigure"
        >
          {{ $t('settings.dataIsolation.configure') }}
        </t-button>
      </div>

      <!-- 未配置：展示数据流向，配置入口在 hero 按钮 -->
      <div v-if="!configured && !showForm" class="di-card di-flow-card">
        <div class="di-card-head"><h3>{{ $t('settings.dataIsolation.flowTitle') }}</h3></div>
        <div class="di-flow">
          <div class="di-node">
            <div class="di-t">{{ $t('settings.dataIsolation.flowPrimaryTitle') }}</div>
            <div class="di-d">{{ $t('settings.dataIsolation.flowPrimaryDesc') }}</div>
          </div>
          <span class="di-arrow" aria-hidden="true">→</span>
          <div class="di-node di-node-strong">
            <div class="di-t">{{ $t('settings.dataIsolation.flowDedicatedTitle') }}</div>
            <div class="di-d">{{ $t('settings.dataIsolation.flowDedicatedDesc') }}</div>
          </div>
        </div>
      </div>

      <!-- 配置表单 -->
      <template v-if="!configured && showForm">
        <div class="di-notice">
          <div class="di-notice-body">
            <h3>{{ $t('settings.dataIsolation.noticeTitle') }}</h3>
            <ul>
              <li>{{ $t('settings.dataIsolation.notice1') }}</li>
              <li>{{ $t('settings.dataIsolation.notice2') }}</li>
              <li>{{ $t('settings.dataIsolation.notice3') }}</li>
            </ul>
            <p class="di-notice-warn">{{ $t('settings.dataIsolation.noticeWarning') }}</p>
          </div>
        </div>

        <div class="di-card di-config">
          <h3 class="di-bar-title">{{ $t('settings.dataIsolation.configTitle') }}</h3>
          <p class="di-config-desc">{{ $t('settings.dataIsolation.configDescription') }}</p>
          <div class="di-form">
            <div class="di-field">
              <label>{{ $t('settings.dataIsolation.addr') }}</label>
              <t-input v-model="form.addr" placeholder="10.0.0.5:5432" :disabled="saving" />
            </div>
            <div class="di-field">
              <label>{{ $t('settings.dataIsolation.database') }}</label>
              <t-input v-model="form.database" placeholder="weknora_chunks" :disabled="saving" />
            </div>
            <div class="di-field">
              <label>{{ $t('settings.dataIsolation.username') }}</label>
              <t-input v-model="form.username" :disabled="saving" />
            </div>
            <div class="di-field">
              <label>{{ $t('settings.dataIsolation.password') }}</label>
              <t-input v-model="form.password" type="password" :disabled="saving" />
            </div>
            <div class="di-field di-field-full">
              <label>{{ $t('settings.dataIsolation.sslMode') }}</label>
              <t-select v-model="form.ssl_mode" :disabled="saving">
                <t-option v-for="mode in sslModes" :key="mode" :value="mode" :label="mode" />
              </t-select>
            </div>
          </div>
          <div class="di-irreversible">
            <span aria-hidden="true">ⓘ</span>
            <span>{{ $t('settings.dataIsolation.irreversible') }}</span>
          </div>
          <div class="di-btn-row">
            <t-button class="di-btn di-btn-ghost" :disabled="saving" @click="cancelConfigure">
              {{ $t('settings.dataIsolation.cancel') }}
            </t-button>
            <t-button
              class="di-btn di-btn-primary"
              :loading="saving"
              :disabled="!canSubmit"
              @click="handleConfigure"
            >
              {{ $t('settings.dataIsolation.confirm') }}
            </t-button>
          </div>
        </div>
      </template>

      <!-- 已配置：展示连接信息与探测能力，不再提供编辑入口 -->
      <template v-if="configured">
        <div class="di-card di-connection-card">
          <div class="di-card-head">
            <h3>{{ $t('settings.dataIsolation.connectionTitle') }}</h3>
            <span class="di-muted">{{ $t('settings.dataIsolation.connectionHint') }}</span>
          </div>
          <div class="di-detail-grid">
            <div v-for="row in detailRows" :key="row.label" class="di-item">
              <div class="di-k">{{ row.label }}</div>
              <div class="di-v" :class="{ 'di-mono': row.mono }">{{ row.value }}</div>
            </div>
          </div>
        </div>

        <div class="di-flow di-flow-standalone">
          <div class="di-node">
            <div class="di-t">{{ $t('settings.dataIsolation.flowPrimaryTitle') }}</div>
            <div class="di-d">{{ $t('settings.dataIsolation.flowPrimaryDesc') }}</div>
          </div>
          <span class="di-arrow" aria-hidden="true">→</span>
          <div class="di-node di-node-strong">
            <div class="di-t">{{ dedicatedNodeTitle }}</div>
            <div class="di-d">{{ $t('settings.dataIsolation.flowDedicatedDesc') }}</div>
          </div>
        </div>
      </template>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { MessagePlugin } from 'tdesign-vue-next'
import { useI18n } from 'vue-i18n'
import { useAuthStore } from '@/stores/auth'
import {
  configureTenantDataPlane,
  getTenantDataPlane,
  type DataPlaneConnectionConfig,
  type TenantDataPlaneStatus,
} from '@/api/tenant'

const { t } = useI18n()
const authStore = useAuthStore()

const tenantId = computed(() => authStore.effectiveTenantId)
const loading = ref(false)
const saving = ref(false)
const showForm = ref(false)
const status = ref<TenantDataPlaneStatus | null>(null)
const sslModes = ['disable', 'require', 'verify-ca', 'verify-full']

interface ConnectionForm {
  addr: string
  database: string
  username: string
  password: string
  ssl_mode: string
}

const emptyForm = (): ConnectionForm => ({
  addr: '',
  database: '',
  username: '',
  password: '',
  ssl_mode: 'require',
})

const form = reactive<ConnectionForm>(emptyForm())
const configured = computed(() => status.value?.configured === true)
const canSubmit = computed(() => !!form.addr.trim() && !!form.username.trim() && !!form.database.trim())

const statusText = computed(() => {
  if (!configured.value) return t('settings.dataIsolation.unconfigured')
  switch (status.value?.status) {
    case 'active':
      return t('settings.dataIsolation.statusActive')
    case 'disabled':
      return t('settings.dataIsolation.statusDisabled')
    default:
      return t('settings.dataIsolation.configured')
  }
})

const statusTone = computed(() => {
  if (!configured.value) return 'gray'
  switch (status.value?.status) {
    case 'active':
      return status.value?.capabilities?.upgrade_error ? 'red' : 'green'
    default:
      return 'gray'
  }
})

const addrValue = computed(() => {
  const config = status.value?.connection_config
  if (!config) return ''
  if (config.addr) return config.addr
  if (!config.host) return ''
  return config.port ? `${config.host}:${config.port}` : config.host
})

const detailRows = computed(() => {
  const current = status.value
  if (!current) return []
  const config = current.connection_config
  const caps = current.capabilities
  const rows: Array<{ label: string; value: string; mono?: boolean }> = []
  if (config) {
    if (addrValue.value) rows.push({ label: t('settings.dataIsolation.addr'), value: addrValue.value, mono: true })
    if (config.database) rows.push({ label: t('settings.dataIsolation.database'), value: config.database, mono: true })
    if (config.username) rows.push({ label: t('settings.dataIsolation.username'), value: config.username, mono: true })
    if (config.password) rows.push({ label: t('settings.dataIsolation.password'), value: config.password, mono: true })
    if (config.ssl_mode) rows.push({ label: t('settings.dataIsolation.sslMode'), value: config.ssl_mode, mono: true })
  }
  rows.push({ label: t('settings.dataIsolation.statusLabel'), value: statusText.value })
  if (typeof caps?.has_vector === 'boolean') {
    rows.push({
      label: t('settings.dataIsolation.vectorSupport'),
      value: caps.has_vector ? t('common.yes') : t('common.no'),
    })
  }
  if (caps) {
    rows.push({
      label: t('settings.dataIsolation.fullTextSupport'),
      value: caps.bm25_dialect && caps.has_bm25_index ? caps.bm25_dialect : t('common.no'),
      mono: !!(caps.bm25_dialect && caps.has_bm25_index),
    })
  }
  if (caps?.upgrade_error) {
    let value = t('settings.dataIsolation.upgradeErrorValue')
    if (caps.schema_dirty) {
      value = t('settings.dataIsolation.upgradeStuckValue', { version: caps.schema_version ?? '' })
    } else if (caps.next_upgrade_at) {
      const next = new Date(caps.next_upgrade_at)
      if (!Number.isNaN(next.getTime())) {
        value = t('settings.dataIsolation.upgradeRetryValue', { time: next.toLocaleString() })
      }
    }
    rows.push({ label: t('settings.dataIsolation.upgradeError'), value })
  }
  if (typeof caps?.schema_version === 'number') {
    rows.push({
      label: t('settings.dataIsolation.schemaVersion'),
      value: String(caps.schema_version),
      mono: true,
    })
  }
  if (current.last_checked_at) {
    const date = new Date(current.last_checked_at)
    rows.push({
      label: t('settings.dataIsolation.lastCheckedAt'),
      value: Number.isNaN(date.getTime()) ? current.last_checked_at : date.toLocaleString(),
    })
  }
  return rows
})

const dedicatedNodeTitle = computed(() => {
  const base = t('settings.dataIsolation.flowDedicatedTitle')
  const database = status.value?.connection_config?.database
  return database ? `${base} · ${database}` : base
})

const resetForm = () => Object.assign(form, emptyForm())

function startConfigure() {
  resetForm()
  showForm.value = true
}

function cancelConfigure() {
  resetForm()
  showForm.value = false
}

async function load() {
  if (!tenantId.value) return
  loading.value = true
  try {
    const res = await getTenantDataPlane(tenantId.value)
    if (!res.success) {
      MessagePlugin.error(res.message || t('settings.dataIsolation.loadFailed'))
      return
    }
    status.value = res.data ?? null
  } finally {
    loading.value = false
  }
}

async function handleConfigure() {
  if (!tenantId.value || !canSubmit.value || saving.value) return
  saving.value = true
  try {
    const payload: DataPlaneConnectionConfig = {
      addr: form.addr.trim(),
      database: form.database.trim(),
      username: form.username.trim(),
      password: form.password,
      ssl_mode: form.ssl_mode,
    }
    const res = await configureTenantDataPlane(tenantId.value, payload)
    if (!res.success) {
      MessagePlugin.error(res.message || t('settings.dataIsolation.configureFailed'))
      return
    }
    showForm.value = false
    resetForm()
    MessagePlugin.success(t('settings.dataIsolation.configureSuccess'))
    if (res.data) {
      status.value = res.data
    } else {
      await load()
    }
  } finally {
    saving.value = false
  }
}

watch(tenantId, () => {
  showForm.value = false
  resetForm()
  status.value = null
  void load()
})

onMounted(load)
</script>

<style scoped lang="less">
.di-root {
  color: var(--td-text-color-primary);
}

.di-page-head h2 {
  font-size: var(--app-text-3xl);
  font-weight: 700;
  margin: 0 0 8px;
}

.di-page-head p {
  margin: 0 0 26px;
  font-size: 14px;
  line-height: 1.6;
  color: var(--td-text-color-secondary);
}

.di-muted {
  color: var(--td-text-color-placeholder);
  font-size: 13px;
}

.di-card {
  border: 1px solid #e7e7e7;
  border-radius: 10px;
  background: #fff;
}

.di-tile {
  width: 44px;
  height: 44px;
  flex: none;
  border-radius: 9px;
  background: #f4f6f5;
  display: grid;
  place-items: center;
  color: #5b6b64;
}

.di-tile svg {
  width: 22px;
  height: 22px;
}

.di-tag {
  border: 0;
  font-size: 12px;
  font-weight: 500;
}

.di-tag-green {
  background: #e8f8ef;
  color: var(--td-success-color);
}

.di-tag-red {
  background: #fdeceb;
  color: var(--td-error-color);
}

.di-tag-gray {
  background: #f2f3f3;
  color: var(--td-text-color-secondary);
}

.di-btn {
  height: 36px;
  padding: 0 18px;
  border-radius: 7px;
  font-size: 14px;
  font-weight: 500;
}

.di-btn-primary {
  background: var(--td-brand-color);
  border-color: var(--td-brand-color);
  color: #fff;
}

.di-btn-primary:disabled {
  background: #e9ecea;
  border-color: #e9ecea;
  color: #a0a7a3;
}

.di-btn-ghost {
  background: #fff;
  border-color: #e7e7e7;
  color: var(--td-text-color-primary);
}

.di-btn-row {
  display: flex;
  justify-content: flex-end;
  gap: 10px;
  margin-top: 22px;
}

.di-hero {
  display: flex;
  align-items: center;
  gap: 18px;
  padding: 22px;
  border: 1px solid #e7e7e7;
  border-radius: 10px;
  background: #fff;
}

.di-hero-on {
  border-color: #cdeedb;
  background: linear-gradient(90deg, #f5fcf8 0%, #fff 62%);
}

.di-hero .di-tile {
  width: 52px;
  height: 52px;
  border-radius: 11px;
}

.di-hero .di-tile svg {
  width: 26px;
  height: 26px;
}

.di-hero-on .di-tile {
  background: #e3f7ec;
  color: var(--td-success-color);
}

.di-hero-main {
  flex: 1;
  min-width: 0;
}

.di-hero-line {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 6px;
}

.di-hero-line h3 {
  font-size: 16px;
  font-weight: 600;
  margin: 0;
}

.di-hero-main p {
  margin: 0;
  font-size: 13px;
  line-height: 1.6;
  color: var(--td-text-color-secondary);
}

.di-notice {
  display: flex;
  gap: 14px;
  background: #f6faf7;
  border: 1px solid #e3f0e7;
  border-radius: 9px;
  padding: 16px 18px;
  margin: 18px 0 24px;
}

.di-notice::before {
  content: "";
  width: 3px;
  flex: none;
  border-radius: 2px;
  background: var(--td-brand-color);
}

.di-notice-body {
  min-width: 0;
}

.di-notice-body h3 {
  font-size: 14px;
  font-weight: 600;
  margin: 0 0 8px;
}

.di-notice-body ul {
  margin: 0;
  padding-left: 18px;
  color: var(--td-text-color-secondary);
  font-size: 13px;
  line-height: 1.9;
}

.di-notice-warn {
  margin: 10px 0 0;
  color: #a06b16;
  font-size: 12px;
}

.di-config {
  padding: 22px;
}

.di-bar-title {
  display: flex;
  align-items: center;
  gap: 9px;
  font-size: 15px;
  font-weight: 600;
  margin: 0 0 4px;
}

.di-bar-title::before {
  content: "";
  width: 3px;
  height: 15px;
  border-radius: 2px;
  background: var(--td-brand-color);
}

.di-config-desc {
  font-size: 13px;
  color: var(--td-text-color-secondary);
  margin: 0 0 20px;
}

.di-form {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 18px 22px;
}

.di-field {
  min-width: 0;
}

.di-field-full {
  grid-column: 1 / -1;
}

.di-field label {
  display: block;
  font-size: 13px;
  font-weight: 500;
  margin-bottom: 8px;
}

.di-field > * {
  width: 100%;
}

.di-irreversible {
  display: flex;
  gap: 8px;
  align-items: center;
  background: #fdf8ec;
  border: 1px solid #f0d9a4;
  border-radius: 7px;
  padding: 11px 14px;
  margin-top: 20px;
  font-size: 12px;
  color: #96661a;
}

.di-connection-card {
  margin-top: 18px;
}

.di-card-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  padding: 20px 22px 10px;
}

.di-card-head h3 {
  font-size: 15px;
  font-weight: 600;
  margin: 0;
}

.di-detail-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 0 28px;
  padding: 6px 22px 20px;
}

.di-item {
  padding: 14px 0;
  border-bottom: 1px solid #eef0ef;
}

.di-item:nth-last-child(-n + 2) {
  border-bottom: 0;
}

.di-k {
  font-size: 12px;
  color: var(--td-text-color-placeholder);
  margin-bottom: 6px;
}

.di-v {
  font-size: 14px;
  font-weight: 500;
  word-break: break-all;
}

.di-mono {
  font-family: "SFMono-Regular", Consolas, monospace;
  font-size: 13px;
}

.di-flow-card {
  margin-top: 18px;
  padding-bottom: 20px;
}

.di-flow {
  display: flex;
  align-items: center;
  gap: 16px;
  margin-top: 18px;
}

.di-flow-standalone {
  margin-top: 18px;
}

.di-flow-card .di-flow {
  padding: 0 22px;
  margin-top: 4px;
}

.di-node {
  flex: 1;
  border: 1px solid #e7e7e7;
  border-radius: 9px;
  padding: 14px 16px;
  background: #fff;
}

.di-node-strong {
  border-color: #cdeedb;
  background: #f7fcf9;
}

.di-t {
  font-size: 13px;
  font-weight: 600;
  margin-bottom: 4px;
  word-break: break-all;
}

.di-d {
  font-size: 12px;
  color: var(--td-text-color-secondary);
  line-height: 1.5;
}

.di-arrow {
  color: var(--td-brand-color);
  font-size: 20px;
  flex: none;
}

.di-loading {
  display: flex;
  gap: 8px;
  align-items: center;
}

@media (max-width: 720px) {
  .di-form,
  .di-detail-grid {
    grid-template-columns: 1fr;
  }

  .di-item:nth-last-child(2) {
    border-bottom: 1px solid #eef0ef;
  }

  .di-flow {
    flex-direction: column;
    align-items: stretch;
  }

  .di-arrow {
    transform: rotate(90deg);
    text-align: center;
  }
}
</style>
