import {
  AlertRecord,
  AlertSeverity,
  AlertType,
  FaaSMetricSnapshot,
  KafkaMetricSnapshot,
  PipelineDefinition,
  PipelineHealthSnapshot
} from '../domain/models.js';

interface EvaluationResult {
  health: PipelineHealthSnapshot;
  alerts: AlertRecord[];
}

export class HealthEngine {
  evaluate(
    pipeline: PipelineDefinition,
    kafkaMetrics: KafkaMetricSnapshot | undefined,
    faasMetrics: FaaSMetricSnapshot | undefined,
    now: Date = new Date()
  ): EvaluationResult {
    const capturedAt = now.toISOString();
    const kafkaHealth = this.evaluateKafkaHealth(pipeline, kafkaMetrics);
    const faasHealth = this.evaluateFaaSHealth(pipeline, faasMetrics);
    const alerts = this.buildAlerts(pipeline, kafkaMetrics, faasMetrics, capturedAt);
    const endToEndHealth = this.evaluateEndToEndHealth(kafkaMetrics, faasMetrics, kafkaHealth, faasHealth);
    const currentErrorRate = this.computeErrorRate(faasMetrics);
    const currentLag = kafkaMetrics?.totalLag ?? 0;
    const currentP95LatencyMs = faasMetrics?.p95LatencyMs ?? 0;
    const lastProgressAt = kafkaMetrics?.lastConsumedAt ?? faasMetrics?.lastInvocationAt;

    let healthScore = 100;
    if (currentLag > pipeline.slaMaxLag) {
      healthScore -= 25;
    }
    if (currentP95LatencyMs > pipeline.slaMaxLatencyMs) {
      healthScore -= 20;
    }
    if (currentErrorRate > pipeline.slaMaxErrorRate) {
      healthScore -= 30;
    }
    if (endToEndHealth === 'stalled') {
      healthScore -= 40;
    }
    if (endToEndHealth === 'failed') {
      healthScore = Math.min(healthScore, 20);
    }

    const health: PipelineHealthSnapshot = {
      pipelineId: pipeline.id,
      capturedAt,
      kafkaHealth,
      faasHealth,
      endToEndHealth,
      healthScore: Math.max(0, Math.min(100, healthScore)),
      summary: this.buildSummary(endToEndHealth, currentLag, currentErrorRate, currentP95LatencyMs),
      currentLag,
      currentErrorRate,
      currentP95LatencyMs,
      lastProgressAt,
      activeAlertCount: alerts.length
    };

    return { health, alerts };
  }

  private evaluateKafkaHealth(pipeline: PipelineDefinition, metrics?: KafkaMetricSnapshot) {
    if (!metrics) {
      return 'unknown' as const;
    }

    if (metrics.sourceStatus === 'failed') {
      return 'failed' as const;
    }

    if (metrics.totalLag > pipeline.slaMaxLag || metrics.backlogGrowthRate > 0) {
      return 'degraded' as const;
    }

    return 'healthy' as const;
  }

  private evaluateFaaSHealth(pipeline: PipelineDefinition, metrics?: FaaSMetricSnapshot) {
    if (!metrics) {
      return 'unknown' as const;
    }

    if (metrics.sourceStatus === 'failed' || metrics.timeoutCount > 0) {
      return 'failed' as const;
    }

    if (metrics.p95LatencyMs > pipeline.slaMaxLatencyMs || this.computeErrorRate(metrics) > pipeline.slaMaxErrorRate) {
      return 'degraded' as const;
    }

    return 'healthy' as const;
  }

  private evaluateEndToEndHealth(
    kafkaMetrics: KafkaMetricSnapshot | undefined,
    faasMetrics: FaaSMetricSnapshot | undefined,
    kafkaHealth: PipelineHealthSnapshot['kafkaHealth'],
    faasHealth: PipelineHealthSnapshot['faasHealth']
  ): PipelineHealthSnapshot['endToEndHealth'] {
    if (!kafkaMetrics && !faasMetrics) {
      return 'idle';
    }

    if (kafkaHealth === 'failed' || faasHealth === 'failed') {
      return 'failed';
    }

    if ((kafkaMetrics?.totalLag ?? 0) > 0 && (faasMetrics?.invocationCount ?? 0) === 0) {
      return 'stalled';
    }

    if (kafkaHealth === 'degraded' || faasHealth === 'degraded') {
      return 'degraded';
    }

    return 'healthy';
  }

  private buildAlerts(
    pipeline: PipelineDefinition,
    kafkaMetrics: KafkaMetricSnapshot | undefined,
    faasMetrics: FaaSMetricSnapshot | undefined,
    capturedAt: string
  ): AlertRecord[] {
    const alerts: AlertRecord[] = [];
    const currentErrorRate = this.computeErrorRate(faasMetrics);

    if (kafkaMetrics && kafkaMetrics.totalLag > pipeline.slaMaxLag) {
      alerts.push(this.createAlert(pipeline.id, 'high_lag', 'warning', 'Kafka lag is above SLA', capturedAt, kafkaMetrics.totalLag, pipeline.slaMaxLag));
    }

    if (kafkaMetrics && kafkaMetrics.sourceStatus === 'failed') {
      alerts.push(this.createAlert(pipeline.id, 'consumer_down', 'critical', 'Kafka consumer is unavailable', capturedAt));
    }

    if (faasMetrics && currentErrorRate > pipeline.slaMaxErrorRate) {
      alerts.push(this.createAlert(pipeline.id, 'faas_error_rate', 'critical', 'FaaS error rate is above SLA', capturedAt, currentErrorRate, pipeline.slaMaxErrorRate));
    }

    if (faasMetrics && faasMetrics.timeoutCount > 0) {
      alerts.push(this.createAlert(pipeline.id, 'faas_timeout', 'critical', 'FaaS timeouts detected', capturedAt, faasMetrics.timeoutCount, 0));
    }

    if (faasMetrics && faasMetrics.p95LatencyMs > pipeline.slaMaxLatencyMs) {
      alerts.push(this.createAlert(pipeline.id, 'sla_breach', 'warning', 'End-to-end latency exceeded SLA', capturedAt, faasMetrics.p95LatencyMs, pipeline.slaMaxLatencyMs));
    }

    if (kafkaMetrics && kafkaMetrics.totalLag > 0 && (faasMetrics?.invocationCount ?? 0) === 0) {
      alerts.push(this.createAlert(pipeline.id, 'stalled', 'critical', 'Kafka backlog is growing but FaaS is not processing', capturedAt, kafkaMetrics.totalLag, 0));
    }

    return alerts;
  }

  private createAlert(
    pipelineId: string,
    type: AlertType,
    severity: AlertSeverity,
    title: string,
    capturedAt: string,
    metricValue?: number,
    thresholdValue?: number
  ): AlertRecord {
    return {
      id: `${pipelineId}:${type}`,
      pipelineId,
      type,
      severity,
      status: 'open',
      title,
      message: title,
      metricValue,
      thresholdValue,
      openedAt: capturedAt,
      lastEvaluatedAt: capturedAt
    };
  }

  private computeErrorRate(metrics?: FaaSMetricSnapshot): number {
    if (!metrics || metrics.invocationCount === 0) {
      return 0;
    }

    return metrics.errorCount / metrics.invocationCount;
  }

  private buildSummary(
    health: PipelineHealthSnapshot['endToEndHealth'],
    lag: number,
    errorRate: number,
    p95LatencyMs: number
  ): string {
    if (health === 'healthy') {
      return `Healthy. Lag=${lag}, errorRate=${errorRate.toFixed(2)}, p95=${p95LatencyMs}ms`;
    }

    if (health === 'idle') {
      return 'Idle. No recent pipeline activity.';
    }

    if (health === 'stalled') {
      return `Stalled. Backlog exists with no active processing. Lag=${lag}`;
    }

    if (health === 'failed') {
      return `Failed. ErrorRate=${errorRate.toFixed(2)}, p95=${p95LatencyMs}ms`;
    }

    return `Degraded. Lag=${lag}, errorRate=${errorRate.toFixed(2)}, p95=${p95LatencyMs}ms`;
  }
}
