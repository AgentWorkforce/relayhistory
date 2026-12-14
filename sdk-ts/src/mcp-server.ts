#!/usr/bin/env node

/** Thin MCP entrypoint for direct `ai-hist/mcp-server` execution. */
import { readFileSync } from 'node:fs';
import { startMcpServer } from './mcp-runtime.js';

const { devDependencies } = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
) as { devDependencies?: Record<string, string> };

// Only this subpath resolves MCP packages from the caller's environment.
// `ai-hist-mcp` resolves its own dependencies and passes them to `mcp-runtime`.
const [{ McpServer }, { StdioServerTransport }, { z }] = await Promise.all([
  import('@modelcontextprotocol/sdk/server/mcp.js'),
  import('@modelcontextprotocol/sdk/server/stdio.js'),
  import('zod'),
]).catch((cause: unknown) => {
  if (cause instanceof Error && 'code' in cause && cause.code === 'ERR_MODULE_NOT_FOUND'
    && /Cannot find package ['"](@modelcontextprotocol\/sdk|zod)['"]/.test(cause.message)) {
    const mcpRange = devDependencies?.['@modelcontextprotocol/sdk'] ?? '^1.32.2';
    const zodRange = devDependencies?.zod ?? '^4.6.7';
    throw new Error(
      'ai-hist/mcp-server requires the MCP runtime packages. Run "npx -y ai-hist-mcp" or install them with '
      + `"npm install @modelcontextprotocol/sdk@${mcpRange} zod@${zodRange}".`,
      { cause },
    );
  }
  throw cause;
});

await startMcpServer({ McpServer, StdioServerTransport, z });
