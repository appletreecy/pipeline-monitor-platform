import { useEffect, useMemo, useState } from 'react'
import './App.css'

type SourceHealth = 'healthy' | 'degraded' | 'failed' | 'unknown'
type PipelineHealth = 'idle' | 'healthy' | 'degraded' | 'stalled' | 'failed'
type AlertSeverity = 'info' | 'warning' | 'critical'

interface PipelineDefinition {
  id: string
  name: string
  ownerTeam: string
  sourceTopic: string
  consumerGroup: string
  faasFunctionName: string
  enabled: boolean
  expectedTrafficMode: string
  slaMaxLatencyMs: number
  slaMaxLag: number
  slaMaxErrorRate: number
  checkIntervalSec: number
}

interface KafkaMetricSnapshot {
  totalLag: number
  produceRatePerSec: number
  consumeRatePerSec: number
  backlogGrowthRate: number
  sourceStatus: SourceHealth
}

interface FaaSMetricSnapshot {
  invocationCount: number
  errorCount: number
  timeoutCount: number
  p95LatencyMs: number
  sourceStatus: SourceHealth
}

interface PipelineHealthSnapshot {
  kafkaHealth: SourceHealth
  faasHealth: SourceHealth
  endToEndHealth: PipelineHealth
  healthScore: number
  summary: string
  currentLag: number
  currentErrorRate: number
  currentP95LatencyMs: number
  activeAlertCount: number
}

interface AlertRecord {
  id: string
  pipelineId: string
  type: string
  severity: AlertSeverity
  title: string
  message: string
  metricValue?: number
  thresholdValue?: number
}

interface PipelineView {
  definition: PipelineDefinition
  kafkaMetrics?: KafkaMetricSnapshot
  faasMetrics?: FaaSMetricSnapshot
  health?: PipelineHealthSnapshot
  alerts: AlertRecord[]
}

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? '/api'

async function fetchJson<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json' },
    ...options,
  })

  if (!response.ok) {
    throw new Error(`Request failed: ${response.status}`)
  }

  return response.json() as Promise<T>
}

function formatPercent(value: number): string {
  return `${(value * 100).toFixed(1)}%`
}

function App() {
  const [pipelines, setPipelines] = useState<PipelineView[]>([])
  const [alerts, setAlerts] = useState<AlertRecord[]>([])
  const [selectedPipelineId, setSelectedPipelineId] = useState<string>('')
  const [loading, setLoading] = useState(true)
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState('')

  const selectedPipeline = useMemo(
    () => pipelines.find((pipeline) => pipeline.definition.id === selectedPipelineId) ?? pipelines[0],
    [pipelines, selectedPipelineId],
  )

  async function loadDashboard(): Promise<void> {
    try {
      setError('')
      const [pipelineResponse, alertResponse] = await Promise.all([
        fetchJson<{ items: PipelineView[] }>('/pipelines'),
        fetchJson<{ items: AlertRecord[] }>('/alerts'),
      ])

      setPipelines(pipelineResponse.items)
      setAlerts(alertResponse.items)

      if (!selectedPipelineId && pipelineResponse.items[0]) {
        setSelectedPipelineId(pipelineResponse.items[0].definition.id)
      }
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : 'Unable to load dashboard data')
    } finally {
      setLoading(false)
      setRefreshing(false)
    }
  }

  useEffect(() => {
    void loadDashboard()
  }, [])

  async function handleRefresh(): Promise<void> {
    try {
      setRefreshing(true)
      await fetchJson('/pipelines/refresh', { method: 'POST' })
      await loadDashboard()
    } catch (refreshError) {
      setError(refreshError instanceof Error ? refreshError.message : 'Unable to refresh pipelines')
      setRefreshing(false)
    }
  }

  const summary = useMemo(() => {
    const total = pipelines.length
    const failed = pipelines.filter((pipeline) => pipeline.health?.endToEndHealth === 'failed').length
    const degraded = pipelines.filter((pipeline) => pipeline.health?.endToEndHealth === 'degraded').length
    const healthy = pipelines.filter((pipeline) => pipeline.health?.endToEndHealth === 'healthy').length
    return { total, failed, degraded, healthy }
  }, [pipelines])

  return (
    <div className="dashboard">
      <header className="topbar">
        <div>
          <p className="eyebrow">Pipeline Monitor Platform</p>
          <h1>Data Pipeline Dashboard</h1>
          <p className="subtitle">Kafka and ByteDance FaaS health in one view.</p>
        </div>
        <button type="button" className="primary-button" onClick={() => void handleRefresh()} disabled={refreshing}>
          {refreshing ? 'Refreshing...' : 'Refresh'}
        </button>
      </header>

      {error ? <div className="banner error">{error}</div> : null}
      {loading ? <div className="banner">Loading dashboard...</div> : null}

      <section className="stats-grid">
        <article className="stat-card">
          <span>Total Pipelines</span>
          <strong>{summary.total}</strong>
        </article>
        <article className="stat-card">
          <span>Healthy</span>
          <strong>{summary.healthy}</strong>
        </article>
        <article className="stat-card">
          <span>Degraded</span>
          <strong>{summary.degraded}</strong>
        </article>
        <article className="stat-card">
          <span>Failed</span>
          <strong>{summary.failed}</strong>
        </article>
      </section>

      <main className="content-grid">
        <section className="panel">
          <div className="panel-header">
            <h2>Pipelines</h2>
            <span>{pipelines.length} items</span>
          </div>
          <div className="pipeline-list">
            {pipelines.map((pipeline) => {
              const isActive = selectedPipeline?.definition.id === pipeline.definition.id
              return (
                <button
                  key={pipeline.definition.id}
                  type="button"
                  className={`pipeline-card ${isActive ? 'active' : ''}`}
                  onClick={() => setSelectedPipelineId(pipeline.definition.id)}
                >
                  <div className="pipeline-card-top">
                    <h3>{pipeline.definition.name}</h3>
                    <span className={`status-pill ${pipeline.health?.endToEndHealth ?? 'idle'}`}>
                      {pipeline.health?.endToEndHealth ?? 'idle'}
                    </span>
                  </div>
                  <p>{pipeline.health?.summary ?? 'No health data yet.'}</p>
                  <div className="pipeline-meta">
                    <span>Owner: {pipeline.definition.ownerTeam}</span>
                    <span>Topic: {pipeline.definition.sourceTopic}</span>
                  </div>
                </button>
              )
            })}
          </div>
        </section>

        <section className="panel">
          <div className="panel-header">
            <h2>Pipeline Detail</h2>
            <span>{selectedPipeline?.definition.id ?? 'None selected'}</span>
          </div>
          {selectedPipeline ? (
            <div className="detail-grid">
              <article className="detail-card">
                <h3>{selectedPipeline.definition.name}</h3>
                <p>{selectedPipeline.health?.summary ?? 'No health summary available.'}</p>
                <dl>
                  <div>
                    <dt>Kafka Health</dt>
                    <dd>{selectedPipeline.health?.kafkaHealth ?? 'unknown'}</dd>
                  </div>
                  <div>
                    <dt>FaaS Health</dt>
                    <dd>{selectedPipeline.health?.faasHealth ?? 'unknown'}</dd>
                  </div>
                  <div>
                    <dt>Score</dt>
                    <dd>{selectedPipeline.health?.healthScore ?? 0}</dd>
                  </div>
                  <div>
                    <dt>Alerts</dt>
                    <dd>{selectedPipeline.health?.activeAlertCount ?? 0}</dd>
                  </div>
                </dl>
              </article>

              <article className="detail-card">
                <h3>Kafka Metrics</h3>
                <dl>
                  <div>
                    <dt>Total Lag</dt>
                    <dd>{selectedPipeline.kafkaMetrics?.totalLag ?? 0}</dd>
                  </div>
                  <div>
                    <dt>Produce Rate</dt>
                    <dd>{selectedPipeline.kafkaMetrics?.produceRatePerSec ?? 0}/s</dd>
                  </div>
                  <div>
                    <dt>Consume Rate</dt>
                    <dd>{selectedPipeline.kafkaMetrics?.consumeRatePerSec ?? 0}/s</dd>
                  </div>
                  <div>
                    <dt>Backlog Growth</dt>
                    <dd>{selectedPipeline.kafkaMetrics?.backlogGrowthRate ?? 0}</dd>
                  </div>
                </dl>
              </article>

              <article className="detail-card">
                <h3>FaaS Metrics</h3>
                <dl>
                  <div>
                    <dt>Invocations</dt>
                    <dd>{selectedPipeline.faasMetrics?.invocationCount ?? 0}</dd>
                  </div>
                  <div>
                    <dt>Error Count</dt>
                    <dd>{selectedPipeline.faasMetrics?.errorCount ?? 0}</dd>
                  </div>
                  <div>
                    <dt>Timeout Count</dt>
                    <dd>{selectedPipeline.faasMetrics?.timeoutCount ?? 0}</dd>
                  </div>
                  <div>
                    <dt>P95 Latency</dt>
                    <dd>{selectedPipeline.faasMetrics?.p95LatencyMs ?? 0} ms</dd>
                  </div>
                </dl>
              </article>

              <article className="detail-card">
                <h3>SLA Check</h3>
                <dl>
                  <div>
                    <dt>Max Lag</dt>
                    <dd>{selectedPipeline.definition.slaMaxLag}</dd>
                  </div>
                  <div>
                    <dt>Max Latency</dt>
                    <dd>{selectedPipeline.definition.slaMaxLatencyMs} ms</dd>
                  </div>
                  <div>
                    <dt>Max Error Rate</dt>
                    <dd>{formatPercent(selectedPipeline.definition.slaMaxErrorRate)}</dd>
                  </div>
                  <div>
                    <dt>Current Error Rate</dt>
                    <dd>{formatPercent(selectedPipeline.health?.currentErrorRate ?? 0)}</dd>
                  </div>
                </dl>
              </article>
            </div>
          ) : (
            <div className="empty-state">No pipeline selected.</div>
          )}
        </section>
      </main>

      <section className="panel">
        <div className="panel-header">
          <h2>Active Alerts</h2>
          <span>{alerts.length} open</span>
        </div>
        {alerts.length > 0 ? (
          <div className="alert-list">
            {alerts.map((alert) => (
              <article key={alert.id} className={`alert-card ${alert.severity}`}>
                <div className="alert-card-top">
                  <strong>{alert.title}</strong>
                  <span className="severity-pill">{alert.severity}</span>
                </div>
                <p>{alert.message}</p>
                <div className="pipeline-meta">
                  <span>Pipeline: {alert.pipelineId}</span>
                  <span>
                    Value: {alert.metricValue ?? '-'} / Threshold: {alert.thresholdValue ?? '-'}
                  </span>
                </div>
              </article>
            ))}
          </div>
        ) : (
          <div className="empty-state">No active alerts.</div>
        )}
      </section>
    </div>
  )
}

export default App
