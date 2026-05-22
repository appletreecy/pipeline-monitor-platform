import Fastify, { FastifyInstance } from 'fastify';
import { registerAlertRoutes } from './routes/alerts.js';
import { registerHealthRoutes } from './routes/health.js';
import { registerPipelineRoutes } from './routes/pipelines.js';
import { MonitorService } from './services/monitor-service.js';

export function buildApp(monitorService: MonitorService): FastifyInstance {
  const app = Fastify({ logger: true });

  registerHealthRoutes(app);
  registerPipelineRoutes(app, monitorService);
  registerAlertRoutes(app, monitorService);

  return app;
}
