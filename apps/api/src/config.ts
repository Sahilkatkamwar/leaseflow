export interface ApiConfig {
  port: number;
  host: string;
  databaseUrl: string;
  redisUrl: string;
}

export function loadApiConfig(): ApiConfig {
  return {
    port: Number(process.env.PORT ?? 3001),
    host: process.env.HOST ?? '0.0.0.0',
    databaseUrl:
      process.env.DATABASE_URL ??
      'postgres://leaseflow:leaseflow@localhost:5432/leaseflow',
    redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
  };
}
