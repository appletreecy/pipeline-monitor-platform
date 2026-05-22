import { FastifyInstance } from 'fastify';
import { MonitorService } from '../services/monitor-service.js';

export async function registerAlertRoutes(app: FastifyInstance, monitorService: MonitorService): Promise<void> {
  app.get('/alerts', async () => ({ items: monitorService.listAlerts() }));
}
