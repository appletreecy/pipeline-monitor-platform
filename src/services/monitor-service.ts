import { FaaSMetricsCollector } from '../integrations/faas/metrics-collector.js';
import { KafkaMetricsCollector } from '../integrations/kafka/metrics-collector.js';
import { InMemoryMonitorRepository } from '../repositories/in-memory-monitor-repository.js';
import { HealthEngine } from './health-engine.js';

export class MonitorService {
  constructor(
    private readonly repository: InMemoryMonitorRepository,
    private readonly kafkaCollector: KafkaMetricsCollector,
    private readonly faasCollector: FaaSMetricsCollector,
    private readonly healthEngine: HealthEngine
  ) {}

  async refreshAll(): Promise<void> {
    const pipelines = this.repository.listPipelines().filter((pipeline) => pipeline.enabled);

    await Promise.all(
      pipelines.map(async (pipeline) => {
        const kafkaMetrics = await this.kafkaCollector.collect(pipeline);
        const faasMetrics = await this.faasCollector.collect(pipeline);

        this.repository.saveKafkaSnapshot(kafkaMetrics);
        this.repository.saveFaaSSnapshot(faasMetrics);

        const result = this.healthEngine.evaluate(pipeline, kafkaMetrics, faasMetrics);
        this.repository.saveHealthSnapshot(result.health);
        this.repository.replaceActiveAlerts(pipeline.id, result.alerts);
      })
    );
  }

  listPipelineViews() {
    return this.repository.listPipelineViews();
  }

  getPipelineView(pipelineId: string) {
    return this.repository.getPipelineView(pipelineId);
  }

  listAlerts() {
    return this.repository.listActiveAlerts();
  }
}
