export interface ProtocolVisual {
  accent: string;
  label: string;
  prefix: string;
}

export function getProtocolVisual(protocol: string): ProtocolVisual {
  switch (protocol) {
    case 'remoteFunc':
      return {
        accent: 'var(--proto-remote)',
        label: 'Remote Function',
        prefix: 'ƒ',
      };
    case 'http':
      return {
        accent: 'var(--proto-http)',
        label: 'HTTP Request',
        prefix: 'HTTP',
      };
    case 'grpc':
      return {
        accent: 'var(--proto-grpc)',
        label: 'gRPC Call',
        prefix: 'RPC',
      };
    case 'local':
      return {
        accent: 'var(--proto-local)',
        label: 'Local Command',
        prefix: '$',
      };
    case 'script':
      return {
        accent: 'var(--proto-script)',
        label: 'Local Script (JS)',
        prefix: 'JS',
      };
    case 'mcp':
      return {
        accent: 'var(--proto-mcp)',
        label: 'MCP Tool',
        prefix: 'MCP',
      };
    default:
      return {
        accent: 'var(--accent-primary)',
        label: protocol || 'Task',
        prefix: '•',
      };
  }
}
