import { statfsSync } from "node:fs";

export type RabbitMqResourceAlarmReason = string | undefined;
export type RabbitMqResourceAlarmName = "memory" | "disk";

export interface RabbitMqResourceAlarmMonitorOptions {
  readonly memoryHighWatermarkBytes: number;
  readonly diskFreeLimitBytes: number | undefined;
  readonly diskPath: string | undefined;
  readonly checkIntervalMs: number;
  readonly onChange: (reason: RabbitMqResourceAlarmReason) => void;
  readonly onError: (error: Error) => void;
}

export class RabbitMqResourceAlarmMonitor {
  private timer: NodeJS.Timeout | undefined;
  private currentReason: RabbitMqResourceAlarmReason;
  private currentAlarms: readonly RabbitMqResourceAlarmName[];
  private diskAlarmActive = false;

  constructor(private readonly options: RabbitMqResourceAlarmMonitorOptions) {
    this.currentReason = undefined;
    this.currentAlarms = [];
  }

  get reason(): RabbitMqResourceAlarmReason {
    return this.currentReason;
  }

  get alarms(): readonly RabbitMqResourceAlarmName[] {
    return this.currentAlarms;
  }

  start(): void {
    if (this.timer !== undefined) {
      return;
    }
    this.refresh();
    this.timer = setInterval(() => this.refresh(), this.options.checkIntervalMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer !== undefined) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  refresh(): void {
    const memoryAlarmActive = process.memoryUsage().rss >= this.options.memoryHighWatermarkBytes;
    if (this.options.diskFreeLimitBytes !== undefined && this.options.diskPath !== undefined) {
      try {
        const disk = statfsSync(this.options.diskPath, { bigint: true });
        this.diskAlarmActive = disk.bavail * disk.bsize < BigInt(this.options.diskFreeLimitBytes);
      } catch (error) {
        this.options.onError(error instanceof Error ? error : new Error(String(error)));
      }
    }

    const activeAlarms: RabbitMqResourceAlarmName[] = [
      ...(memoryAlarmActive ? ["memory" as const] : []),
      ...(this.diskAlarmActive ? ["disk" as const] : []),
    ];
    const reason = activeAlarms.length === 0
      ? undefined
      : activeAlarms.length === 1
        ? activeAlarms[0] + " alarm"
        : activeAlarms.join(" and ") + " alarms";
    this.currentAlarms = activeAlarms;
    if (reason !== this.currentReason) {
      this.currentReason = reason;
      this.options.onChange(reason);
    }
  }
}
