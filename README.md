# Pipeline Monitor Platform

Backend-first TypeScript starter for monitoring data pipelines whose data flows through Kafka and ByteDance FaaS.

## Endpoints

- `GET /health`
- `GET /pipelines`
- `GET /pipelines/:pipelineId`
- `GET /alerts`
- `POST /pipelines/refresh`

## Run

```bash
cp .env.example .env
npm install
npm run dev
```
