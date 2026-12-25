export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

const LEVEL_PRIORITY: Record<LogLevel, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

export interface Logger {
  debug(fields: Record<string, unknown>, msg: string): void;
  info(fields: Record<string, unknown>, msg: string): void;
  warn(fields: Record<string, unknown>, msg: string): void;
  error(fields: Record<string, unknown>, msg: string): void;
}

export function createLogger(service: string, minLevel?: LogLevel): Logger {
  const configured =
    minLevel ??
    ((process.env.LOG_LEVEL as LogLevel | undefined) ?? 'info');
  const threshold = LEVEL_PRIORITY[configured] ?? LEVEL_PRIORITY.info;

  const log = (level: LogLevel, fields: Record<string, unknown>, msg: string) => {
    if (LEVEL_PRIORITY[level] < threshold) {
      return;
    }
    const line = JSON.stringify({
      ts: new Date().toISOString(),
      level,
      service,
      msg,
      ...fields,
    });
    if (level === 'error') {
      console.error(line);
    } else if (level === 'warn') {
      console.warn(line);
    } else {
      console.log(line);
    }
  };

  return {
    debug: (fields, msg) => log('debug', fields, msg),
    info: (fields, msg) => log('info', fields, msg),
    warn: (fields, msg) => log('warn', fields, msg),
    error: (fields, msg) => log('error', fields, msg),
  };
}
