import { FaaSMetricSnapshot, PipelineDefinition } from '../../domain/models.js';

export class FaaSMetricsCollector {
  async collect(pipeline: PipelineDefinition): Promise<FaaSMetricSnapshot> {
    const now = new Date().toISOString();

    // Placeholder for real ByteDance FaaS metrics integration.
    return {
      pipelineId: pipeline.id,
      capturedAt: now,
      functionName: pipeline.faasFunctionName,
      invocationCount: pipeline.id === 'billing-pipeline' ? 40 : 120,
      successCount: pipeline.id === 'billing-pipeline' ? 34 : 119,
      errorCount: pipeline.id === 'billing-pipeline' ? 6 : 1,
      timeoutCount: pipeline.id === 'billing-pipeline' ? 1 : 0,
      retryCount: pipeline.id === 'billing-pipeline' ? 3 : 0,
      avgLatencyMs: pipeline.id === 'billing-pipeline' ? 900 : 120,
      p95LatencyMs: pipeline.id === 'billing-pipeline' ? 1700 : 250,
      p99LatencyMs: pipeline.id === 'billing-pipeline' ? 2400 : 300,
      concurrency: pipeline.id === 'billing-pipeline' ? 12 : 4,
      throttleCount: 0,
      lastInvocationAt: now,
      sourceStatus: 'healthy'
    };
  }
}
