import type { ActionResult, Capabilities, Category, Diagnostics, ErrorReport, EventDefinition, ExportProtocol, Limits, LogReport, QueueConfig } from './index.js';
export interface BrowserConfig {
  app_id: string; app_version: string;
  endpoint?: string | null; ingestion_token?: string | null;
  export_protocol?: ExportProtocol;
  otlp_headers?: Record<string, string>;
  allow_insecure_loopback?: boolean;
  consent?: Partial<Record<Category, boolean>>;
  essential_operations_reviewed?: boolean;
  queue?: QueueConfig; limits?: Limits;
}
export declare function createBrowserTelemetry(config: BrowserConfig, options?: { wasmModule?: unknown; wasmInput?: unknown }): Promise<BrowserTelemetry>;
export declare class BrowserTelemetry {
  private constructor();
  setConsent(category: Category, enabled: boolean): void;
  event(name: string, properties?: Record<string, unknown>): void;
  registerEvent(definition: EventDefinition): void;
  action(id: string, options?: { result?: ActionResult }): void;
  captureError(code: string, message?: string): void;
  reportErrorWithStack(report: ErrorReport, stacktrace: string): void;
  /** `message` and text in `info` are sent as written, up to 500 characters each. `stacktrace` needs extended support consent. */
  log(report: LogReport, options?: { message?: string; info?: Record<string, string | number | boolean>; stacktrace?: string }): void;
  increment(name: string, amount?: number): void;
  span(name: string): () => void;
  diagnostics(): Diagnostics;
  capabilities(): Capabilities;
  flush(timeoutMs?: number): Promise<void>;
  shutdown(timeoutMs?: number): Promise<void>;
  close(timeoutMs?: number): Promise<void>;
}
