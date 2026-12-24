/* tslint:disable */
/* eslint-disable */
export function wasm_start(): void;
export function propose_conf_change(handle: number, node_id: string, add: boolean): void;
export function propose_learner_change(handle: number, node_id: string, add: boolean): void;
export function apply_conf_change(handle: number, data: Uint8Array): any;
export function persist_ready(handle: number): void;
export function advance_append(handle: number): any;
export function advance_apply(handle: number): void;
export function advance(handle: number): void;
export function campaign(handle: number): void;
export function status(handle: number): any;
export function step(handle: number, msg: any): void;
export function propose(handle: number, data: Uint8Array): void;
export function create_node(opts: any): number;
export function seed_storage(handle: number, bootstrap: any): void;
export function free(handle: number): void;
export function tick(handle: number): void;
export function has_ready(handle: number): boolean;
export function take_ready(handle: number): any;
