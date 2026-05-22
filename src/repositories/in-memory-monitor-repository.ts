import {
  AlertRecord,
  FaaSMetricSnapshot,
  KafkaMetricSnapshot,
  PipelineDefinition,
  PipelineHealthSnapshot,
  PipelineView
} from '../domain/models.js';
import { MonitorRepository } from './monitor-repository.js';

export class InMemoryMonitorRepository implements MonitorRepository {
  private readonly pipelines = new Map<string, PipelineDefinition>();
  private readonly kafkaSnapshots = new Map<string, KafkaMetricSnapshot>();
  private readonly faasSnapshots = new Map<string, FaaSMetricSnapshot>();
  private readonly healthSnapshots = new Map<string, PipelineHealthSnapshot>();
  private readonly activeAlerts = new Map<string, AlertRecord[]>();

  constructor(seedPipelines: PipelineDefinition[]) {
    seedPipelines.forEach((pipeline) => this.pipelines.set(pipeline.id, pipeline));
  }

  listPipelines(): PipelineDefinition[] {
    return [...this.pipelines.values()];
  }

  getPipeline(pipelineId: string): PipelineDefinition | undefined {
    return this.pipelines.get(pipelineId);
  }

  saveKafkaSnapshot(snapshot: KafkaMetricSnapshot): void {
    this.kafkaSnapshots.set(snapshot.pipelineId, snapshot);
  }

  saveFaaSSnapshot(snapshot: FaaSMetricSnapshot): void {
    this.faasSnapshots.set(snapshot.pipelineId, snapshot);
  }

  saveHealthSnapshot(snapshot: PipelineHealthSnapshot): void {
    this.healthSnapshots.set(snapshot.pipelineId, snapshot);
  }

  replaceActiveAlerts(pipelineId: string, alerts: AlertRecord[]): void {
    this.activeAlerts.set(pipelineId, alerts);
  }

  getLatestKafkaSnapshot(pipelineId: string): KafkaMetricSnapshot | undefined {
    return this.kafkaSnapshots.get(pipelineId);
  }

  getLatestFaaSSnapshot(pipelineId: string): FaaSMetricSnapshot | undefined {
    return this.faasSnapshots.get(pipelineId);
  }

  getLatestHealthSnapshot(pipelineId: string): PipelineHealthSnapshot | undefined {
    return this.healthSnapshots.get(pipelineId);
  }

  listActiveAlerts(pipelineId?: string): AlertRecord[] {
    if (pipelineId) {
      return this.activeAlerts.get(pipelineId) ?? [];
    }

    return [...this.activeAlerts.values()].flat();
  }

  listPipelineViews(): PipelineView[] {
    return this.listPipelines().map((definition) => ({
      definition,
      kafkaMetrics: this.getLatestKafkaSnapshot(definition.id),
      faasMetrics: this.getLatestFaaSSnapshot(definition.id),
      health: this.getLatestHealthSnapshot(definition.id),
      alerts: this.listActiveAlerts(definition.id)
    }));
  }

  getPipelineView(pipelineId: string): PipelineView | undefined {
    const definition = this.getPipeline(pipelineId);
    if (!definition) {
      return undefined;
    }

    return {
      definition,
      kafkaMetrics: this.getLatestKafkaSnapshot(pipelineId),
      faasMetrics: this.getLatestFaaSSnapshot(pipelineId),
      health: this.getLatestHealthSnapshot(pipelineId),
      alerts: this.listActiveAlerts(pipelineId)
    };
  }
}
