export type TrafficMode = 'continuous' | 'batch' | 'scheduled';
export type SourceHealth = 'healthy' | 'degraded' | 'failed' | 'unknown';
export type PipelineHealth = 'idle' | 'healthy' | 'degraded' | 'stalled' | 'failed';
export type AlertSeverity = 'info' | 'warning' | 'critical';
export type AlertStatus = 'open' | 'acknowledged' | 'resolved';
export type AlertType =
  | 'high_lag'
  | 'stalled'
  | 'faas_error_rate'
  | 'faas_timeout'
  | 'sla_breach'
  | 'consumer_down'
  | 'no_traffic';

export interface PipelineDefinition {
  id: string;
  name: string;
  ownerTeam: string;
  sourceTopic: string;
  consumerGroup: string;
  faasFunctionName: string;
  enabled: boolean;
  expectedTrafficMode: TrafficMode;
  slaMaxLatencyMs: number;
  slaMaxLag: number;
  slaMaxErrorRate: number;
  checkIntervalSec: number;
}

export interface KafkaMetricSnapshot {
  pipelineId: string;
  capturedAt: string;
  topic: string;
  consumerGroup: string;
  produceRatePerSec: number;
  consumeRatePerSec: number;
  totalLag: number;
  maxPartitionLag: number;
  backlogGrowthRate: number;
  lastProducedAt?: string;
  lastConsumedAt?: string;
  sourceStatus: SourceHealth;
}

export interface FaaSMetricSnapshot {
  pipelineId: string;
  capturedAt: string;
  functionName: string;
  invocationCount: number;
  successCount: number;
  errorCount: number;
  timeoutCount: number;
  retryCount: number;
  avgLatencyMs: number;
  p95LatencyMs: number;
  p99LatencyMs: number;
  concurrency?: number;
  throttleCount?: number;
  lastInvocationAt?: string;
  sourceStatus: SourceHealth;
}

export interface PipelineHealthSnapshot {
  pipelineId: string;
  capturedAt: string;
  kafkaHealth: SourceHealth;
  faasHealth: SourceHealth;
  endToEndHealth: PipelineHealth;
  healthScore: number;
  summary: string;
  currentLag: number;
  currentErrorRate: number;
  currentP95LatencyMs: number;
  lastProgressAt?: string;
  activeAlertCount: number;
}

export interface AlertRecord {
  id: string;
  pipelineId: string;
  type: AlertType;
  severity: AlertSeverity;
  status: AlertStatus;
  title: string;
  message: string;
  metricValue?: number;
  thresholdValue?: number;
  openedAt: string;
  acknowledgedAt?: string;
  resolvedAt?: string;
  lastEvaluatedAt: string;
}

export interface PipelineView {
  definition: PipelineDefinition;
  kafkaMetrics?: KafkaMetricSnapshot;
  faasMetrics?: FaaSMetricSnapshot;
  health?: PipelineHealthSnapshot;
  alerts: AlertRecord[];
}
