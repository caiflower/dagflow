import type { Locale } from './index';

const PROTOCOL_DESCRIPTIONS: Record<string, Record<Locale, string>> = {
  http: {
    zh: '通过 HTTP REST API 调用远程服务',
    en: 'Invoke remote services via HTTP REST API',
  },
  grpc: {
    zh: '通过 gRPC 调用远程服务',
    en: 'Invoke remote services via gRPC',
  },
  remoteFunc: {
    zh: '调度远程三方节点执行函数',
    en: 'Dispatch functions to registered remote worker nodes',
  },
  script: {
    zh: '执行轻量 JavaScript 脚本，支持引用环境变量与发起 HTTP 请求',
    en: 'Run lightweight JavaScript in a sandbox with encrypted env vars and HTTP support',
  },
};

const FIELD_LABELS: Record<string, Record<Locale, string>> = {
  // Common retry & async fields
  timeout: { zh: '超时时间(秒)', en: 'Timeout (s)' },
  retry: { zh: '重试次数', en: 'Max retries' },
  retryInterval: { zh: '重试间隔(秒)', en: 'Retry interval (s)' },
  uncancellable: { zh: '不可取消', en: 'Uncancellable' },
  execMode: { zh: '执行模式', en: 'Execution mode' },
  taskTimeout: { zh: '异步总超时(秒)', en: 'Async total timeout (s)' },
  heartbeatTimeout: { zh: '进度保活超时(秒)', en: 'Heartbeat timeout (s)' },

  // HTTP
  url: { zh: '请求地址', en: 'Request URL' },
  'http.method': { zh: '请求方法', en: 'HTTP method' },
  headers: { zh: '请求头', en: 'Headers' },

  // gRPC
  address: { zh: '服务地址', en: 'Service address' },
  service: { zh: '服务名', en: 'Service name' },
  'grpc.method': { zh: '方法名', en: 'Method name' },

  // RemoteFunc
  funcName: { zh: '函数名', en: 'Function name' },

  // Script
  code: { zh: '脚本代码 (JavaScript)', en: 'Script code (JavaScript)' },
  envKeys: { zh: '环境变量', en: 'Environment variables' },
  allowHttp: { zh: '允许 HTTP 请求', en: 'Allow HTTP requests' },
};

const FIELD_DESCRIPTIONS: Record<string, Record<Locale, string>> = {
  url: { zh: 'HTTP 请求 URL', en: 'Target HTTP endpoint URL' },
  headers: { zh: 'JSON 格式的请求头', en: 'Request headers in JSON format' },
  address: { zh: 'gRPC 服务地址 (host:port)', en: 'gRPC endpoint address (host:port)' },
  service: { zh: 'gRPC 服务全限定名', en: 'Fully qualified gRPC service name' },
  'grpc.method': { zh: 'gRPC 方法名', en: 'gRPC method name' },
  funcName: { zh: '远程函数名称', en: 'Registered remote function name' },
  retry: { zh: '失败后的最大重试次数（0 表示不重试）', en: 'Maximum retry attempts on failure (0 disables retry)' },
  retryInterval: { zh: '每次重试之间的等待秒数', en: 'Delay in seconds between retry attempts' },
  uncancellable: { zh: '勾选后，该节点一旦开始执行或已完成，整个任务将不可取消', en: 'Once started or completed, the whole execution can no longer be cancelled' },
  execMode: { zh: 'sync 同步等待结果，async 异步提交后由客户端上报进度与结果', en: 'sync waits for completion; async submits and receives progress/result callbacks' },
  taskTimeout: { zh: 'execMode=async 时任务最大允许执行时长', en: 'Maximum total runtime allowed when execMode is async' },
  heartbeatTimeout: { zh: 'execMode=async 时超过该时间未收到 ReportProgress 则判超时', en: 'Timeout if no ReportProgress heartbeat is received in async mode' },
};

export function getProtocolDescription(locale: Locale, protocolName: string, fallback: string): string {
  return PROTOCOL_DESCRIPTIONS[protocolName]?.[locale] ?? fallback;
}

export function getProtocolFieldLabel(
  locale: Locale,
  protocolName: string,
  fieldName: string,
  fallback: string,
): string {
  return FIELD_LABELS[`${protocolName}.${fieldName}`]?.[locale] ?? FIELD_LABELS[fieldName]?.[locale] ?? fallback;
}

export function getProtocolFieldDescription(
  locale: Locale,
  protocolName: string,
  fieldName: string,
  fallback?: string,
): string | undefined {
  return (
    FIELD_DESCRIPTIONS[`${protocolName}.${fieldName}`]?.[locale] ??
    FIELD_DESCRIPTIONS[fieldName]?.[locale] ??
    fallback
  );
}
