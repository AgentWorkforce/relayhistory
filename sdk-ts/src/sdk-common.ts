/** Shared SDK errors, provider vocabulary, and database path defaults. */
import { homedir } from 'node:os';
import { join } from 'node:path';

export const SESSION_CATALOG_CONTRACT_VERSION = 8;
export const SESSION_HYDRATION_CONTRACT_VERSION = 3;
export const SESSION_RELATIONSHIP_CONTRACT_VERSION = 2;
export const SESSION_EVIDENCE_CONTRACT_VERSION = 5;
export const SESSION_USAGE_CONTRACT_VERSION = 3;

/**
 * The provider ids this build knows, as a value. `Source` is derived from it
 * so the runtime checks below and the compile-time type cannot drift apart,
 * and it is the same list the MCP server's `SOURCE` enum publishes.
 */
// BEGIN GENERATED PROVIDER SOURCES
export const SOURCES = Object.freeze([
  'claude',
  'codex',
  'cursor',
  'grok',
  'opencode',
  'muse',
  'devin',
  'pi',
  'hermes',
  'omp',
  'antigravity',
  'copilot',
  'qwen-code',
  'kimi',
  'cline',
  'codebuddy',
  'cortex',
  'deepagents',
  'droid',
  'goose',
  'junie',
  'kilo',
  'mistral-vibe',
  'qoder',
  'vtcode',
  'grok-bot',
  'openclaw',
  'capy',
  'claude-cowork',
  'aside',
] as const);
// END GENERATED PROVIDER SOURCES

export type Source = (typeof SOURCES)[number];

/**
 * The evidence kinds a provider adapter can produce, in the canonical order
 * the native layer reports them. Kept as a value so runtime validation and
 * the compile-time type cannot drift apart.
 */
export const EVIDENCE_KINDS = Object.freeze([
  'history',
  'session_event',
  'tool_call',
  'file_edit',
  'relationship',
  'commit_link',
  'session_marker',
] as const);

export type EvidenceKind = (typeof EVIDENCE_KINDS)[number];

/** The kinds a session must cover for hydration to report `full`. */
export const FULL_SESSION_KINDS: readonly EvidenceKind[] = Object.freeze([
  'history',
  'session_event',
  'tool_call',
  'file_edit',
  'relationship',
] as const);
/** A source that can identify a session catalog entry: every source. */
export type CatalogSource = Source;
export const CATALOG_SOURCES: readonly CatalogSource[] = SOURCES;

const SOURCE_SET: ReadonlySet<string> = new Set(SOURCES);
const CATALOG_SOURCE_SET: ReadonlySet<string> = new Set(CATALOG_SOURCES);

/** Return whether an unknown value is a source recognized by this SDK build. */
export function isSource(value: unknown): value is Source {
  return typeof value === 'string' && SOURCE_SET.has(value);
}

/** Return whether an unknown value can identify a session catalog entry. */
export function isCatalogSource(value: unknown): value is CatalogSource {
  return typeof value === 'string' && CATALOG_SOURCE_SET.has(value);
}

export type SessionScope = 'local' | 'remote' | 'all';
export type SessionLocation = Exclude<SessionScope, 'all'>;

export class RelayHistoryError extends Error {
  constructor(message: string, readonly code: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class UnsupportedPlatformError extends RelayHistoryError {}
export class NativePackageMissingError extends RelayHistoryError {}
export class NativeLoadError extends RelayHistoryError {}
export class NativeContractMismatchError extends RelayHistoryError {}
export class DatabaseOpenError extends RelayHistoryError {}
export class InvalidArgumentError extends RelayHistoryError {}
export class UnsupportedOperationError extends RelayHistoryError {}
export class SessionNotFoundError extends RelayHistoryError {}
export class SessionSourceUnavailableError extends RelayHistoryError {}
export class SessionSourceMismatchError extends RelayHistoryError {}
export class HydrationUnsupportedError extends RelayHistoryError {}
export class HydrationFailedError extends RelayHistoryError {}
export class ConnectorNotConfiguredError extends RelayHistoryError {}
export class AuthenticationExpiredError extends RelayHistoryError {}
export class PermissionDeniedError extends RelayHistoryError {}
export class EvidencePartialError extends RelayHistoryError {}
export class ConnectorFailureError extends RelayHistoryError {}

export function defaultDbPath(): string {
  if (process.env.AI_HIST_DB !== undefined) return process.env.AI_HIST_DB;
  if (process.env.XDG_DATA_HOME !== undefined) {
    return join(process.env.XDG_DATA_HOME, 'ai-hist', 'ai-history.db');
  }
  return join(homedir(), '.local', 'share', 'ai-hist', 'ai-history.db');
}
