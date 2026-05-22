import {
  AlertRecord,
  FaaSMetricSnapshot,
  KafkaMetricSnapshot,
  PipelineDefinition,
  PipelineHealthSnapshot,
  PipelineView
} from '../domain/models.js';

export interface MonitorRepository {
  listPipelines(): PipelineDefinition[];
  getPipeline(pipelineId: string): PipelineDefinition | undefined;
  saveKafkaSnapshot(snapshot: KafkaMetricSnapshot): void;
  saveFaaSSnapshot(snapshot: FaaSMetricSnapshot): void;
  saveHealthSnapshot(snapshot: PipelineHealthSnapshot): void;
  replaceActiveAlerts(pipelineId: string, alerts: AlertRecord[]): void;
  getLatestKafkaSnapshot(pipelineId: string): KafkaMetricSnapshot | undefined;
  getLatestFaaSSnapshot(pipelineId: string): FaaSMetricSnapshot | undefined;
  getLatestHealthSnapshot(pipelineId: string): PipelineHealthSnapshot | undefined;
  listActiveAlerts(pipelineId?: string): AlertRecord[];
  listPipelineViews(): PipelineView[];
  getPipelineView(pipelineId: string): PipelineView | undefined;
}
