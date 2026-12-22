export type WasmSource = string | URL | Response | BufferSource | WebAssembly.Module;

export interface WasmStatus {
  initialized: boolean;
  refCount: number;
  freed: boolean;
  autoFreeDisabled: boolean;
}

export function loadWasm(customWasmUrl?: WasmSource): Promise<Record<string, unknown>>;
export function wasmReady(): Record<string, unknown>;
export function isWasmReady(): boolean;
export function ready(customWasmUrl?: WasmSource): Promise<void>;
export function shutdownWasm(): Promise<void>;
export function shutdownAll(): Promise<void>;
export function disableAutoFree(): void;
export function retainWasm(retain?: boolean): void;
export function getWasmInstance(options?: { customWasmUrl?: WasmSource }): Promise<Record<string, unknown>>;
export function getWasmStatus(): WasmStatus;
export function controlledShutdownWasm(): Promise<void>;
