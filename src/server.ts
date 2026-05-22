import { loadConfig } from './config/env.js';
import { PipelineDefinition } from './domain/models.js';
import { FaaSMetricsCollector } from './integrations/faas/metrics-collector.js';
import { KafkaMetricsCollector } from './integrations/kafka/metrics-collector.js';
import { buildApp } from './app.js';
import { InMemoryMonitorRepository } from './repositories/in-memory-monitor-repository.js';
import { HealthEngine } from './services/health-engine.js';
import { MonitorService } from './services/monitor-service.js';

const seedPipelines: PipelineDefinition[] = [
  {
    id: 'orders-pipeline',
    name: 'Orders Pipeline',
    ownerTeam: 'data-platform',
    sourceTopic: 'orders.events',
    consumerGroup: 'orders-monitor-cg',
    faasFunctionName: 'orders-transformer',
    enabled: true,
    expectedTrafficMode: 'continuous',
    slaMaxLatencyMs: 500,
    slaMaxLag: 100,
    slaMaxErrorRate: 0.02,
    checkIntervalSec: 30
  },
  {
    id: 'billing-pipeline',
    name: 'Billing Pipeline',
    ownerTeam: 'finance-platform',
    sourceTopic: 'billing.events',
    consumerGroup: 'billing-monitor-cg',
    faasFunctionName: 'billing-enricher',
    enabled: true,
    expectedTrafficMode: 'continuous',
    slaMaxLatencyMs: 1000,
    slaMaxLag: 150,
    slaMaxErrorRate: 0.05,
    checkIntervalSec: 30
  }
];

async function main(): Promise<void> {
  const config = loadConfig();
  const repository = new InMemoryMonitorRepository(seedPipelines);
  const monitorService = new MonitorService(
    repository,
    new KafkaMetricsCollector(),
    new FaaSMetricsCollector(),
    new HealthEngine()
  );

  await monitorService.refreshAll();

  const app = buildApp(monitorService);
  await app.listen({ host: config.HOST, port: config.PORT });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
