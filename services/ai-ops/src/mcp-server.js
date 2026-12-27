#!/usr/bin/env node
/**
 * Blinkut Flash Sale - Real Model Context Protocol (MCP) Server (stdio JSON-RPC 2.0)
 * Exposes live Prometheus metrics, structured JSONL log search, health checks,
 * outbox inspection, and zero-oversell audit tools to any MCP-compatible AI client.
 */
const readline = require('readline');
const {
  queryPrometheus,
  queryPrometheusRange,
  searchLogs,
  getServiceHealth,
  checkOversellInvariant,
  getOutboxStatus,
  analyzeIncident,
} = require('./tools');

const TOOL_DEFINITIONS = [
  {
    name: 'query_prometheus',
    description: 'Run a live PromQL query against Blinkut Prometheus instance.',
    inputSchema: {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'PromQL query string' },
        start: { type: 'string', description: 'Optional ISO start timestamp for range query' },
        end: { type: 'string', description: 'Optional ISO end timestamp for range query' },
        step: { type: 'string', description: 'Optional step e.g. 15s' },
      },
      required: ['query'],
    },
  },
  {
    name: 'search_logs',
    description: 'Search real structured JSONL logs across Blinkut services.',
    inputSchema: {
      type: 'object',
      properties: {
        service: { type: 'string', description: 'Filter by service name' },
        level: { type: 'string', description: 'Filter by log level (info, warn, error)' },
        query: { type: 'string', description: 'Substring search term' },
        correlation_id: { type: 'string', description: 'Trace by correlation ID' },
        limit: { type: 'number', description: 'Max entries (default 50)' },
      },
    },
  },
  {
    name: 'get_service_health',
    description: 'Probe live /health endpoints for all Blinkut services.',
    inputSchema: { type: 'object', properties: {} },
  },
  {
    name: 'check_oversell_invariant',
    description: 'Verify zero-oversell invariant directly against Inventory Service PostgreSQL audit.',
    inputSchema: { type: 'object', properties: {} },
  },
  {
    name: 'get_outbox_status',
    description: 'Inspect pending, published, and failed transactional outbox counts.',
    inputSchema: { type: 'object', properties: {} },
  },
  {
    name: 'analyze_incident',
    description: 'Correlate live logs, Prometheus RED metrics, outbox lag, and oversell status to answer an operational question.',
    inputSchema: {
      type: 'object',
      properties: {
        question: { type: 'string', description: 'e.g. Why did checkout errors spike at 20:03?' },
      },
      required: ['question'],
    },
  },
];

function send(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

async function handleToolCall(name, args = {}) {
  switch (name) {
    case 'query_prometheus':
      return args.start && args.end
        ? queryPrometheusRange(args.query, args.start, args.end, args.step)
        : queryPrometheus(args.query);
    case 'search_logs':
      return searchLogs(args);
    case 'get_service_health':
      return getServiceHealth();
    case 'check_oversell_invariant':
      return checkOversellInvariant();
    case 'get_outbox_status':
      return getOutboxStatus();
    case 'analyze_incident':
      return analyzeIncident(args.question || 'What is the current system status?');
    default:
      throw new Error(`Unknown MCP tool: ${name}`);
  }
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

rl.on('line', async (line) => {
  if (!line.trim()) return;
  let req;
  try {
    req = JSON.parse(line);
  } catch {
    return;
  }

  const { id, method, params } = req;

  try {
    if (method === 'initialize') {
      send({
        jsonrpc: '2.0',
        id,
        result: {
          protocolVersion: '2024-11-05',
          capabilities: { tools: {} },
          serverInfo: { name: 'blinkut-ai-ops-mcp', version: '1.0.0' },
        },
      });
    } else if (method === 'notifications/initialized') {
      // no response required
    } else if (method === 'tools/list') {
      send({ jsonrpc: '2.0', id, result: { tools: TOOL_DEFINITIONS } });
    } else if (method === 'tools/call') {
      const result = await handleToolCall(params?.name, params?.arguments);
      send({
        jsonrpc: '2.0',
        id,
        result: {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
        },
      });
    } else if (id !== undefined) {
      send({
        jsonrpc: '2.0',
        id,
        error: { code: -32601, message: `Method not found: ${method}` },
      });
    }
  } catch (err) {
    if (id !== undefined) {
      send({
        jsonrpc: '2.0',
        id,
        error: { code: -32000, message: err.message },
      });
    }
  }
});
