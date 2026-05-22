import { FastifyInstance } from 'fastify';
import { MonitorService } from '../services/monitor-service.js';

export async function registerPipelineRoutes(app: FastifyInstance, monitorService: MonitorService): Promise<void> {
  app.get('/pipelines', async () => ({ items: monitorService.listPipelineViews() }));

  app.get<{ Params: { pipelineId: string } }>('/pipelines/:pipelineId', async (request, reply) => {
    const pipeline = monitorService.getPipelineView(request.params.pipelineId);
    if (!pipeline) {
      return reply.code(404).send({ message: 'Pipeline not found' });
    }

    return pipeline;
  });

  app.post('/pipelines/refresh', async () => {
    await monitorService.refreshAll();
    return { refreshed: true, timestamp: new Date().toISOString() };
  });
}
