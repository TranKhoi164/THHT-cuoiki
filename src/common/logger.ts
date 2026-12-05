// Logger JSON lines dùng chung. Mỗi tiến trình ghi 1 file riêng: logs/<consumer>-<instance>.log
import fs from 'node:fs';
import path from 'node:path';
import { LOG_DIR } from './config';
import { short } from './cli';

export type Status =
  | 'PUBLISHED' // publisher: broker đã xác nhận (publisher confirm)
  | 'UNROUTABLE' // publisher: không có queue nào nhận (mandatory bị trả về)
  | 'PUBLISH_RETRY' // publisher: lỗi kết nối, đang gửi lại
  | 'STARTED' // consumer bắt đầu nghe queue
  | 'RECEIVED' // nhận message
  | 'ACK' // xử lý thành công, đã ack
  | 'DUPLICATE' // bản giao lại của event đã xử lý → bỏ qua nghiệp vụ, vẫn ack
  | 'REJECTED' // message sai hợp đồng → nack(requeue=false) → DLQ
  | 'FAILED' // lỗi khi xử lý → nack(requeue=false) → DLQ
  | 'CRASH'; // worker cố ý thoát (test redelivery)

export interface LogEntry {
  ts: string;
  consumer: string;
  instance: string;
  status: Status;
  queue?: string;
  event_id?: string;
  redelivered?: boolean;
  bad?: boolean;
  detail?: string;
}

export type LogInput = Omit<LogEntry, 'ts' | 'consumer' | 'instance'>;

export function createLogger(consumer: string, instance: string) {
  fs.mkdirSync(LOG_DIR, { recursive: true });
  const file = path.join(LOG_DIR, `${consumer}-${instance}.log`);
  return (input: LogInput) => {
    const entry: LogEntry = { ts: new Date().toISOString(), consumer, instance, ...input };
    // Ghi đồng bộ để log không bị mất khi tiến trình thoát đột ngột (test crash).
    fs.appendFileSync(file, JSON.stringify(entry) + '\n');
    const time = entry.ts.slice(11, 23);
    const flags = entry.redelivered ? ' [redelivered]' : '';
    const detail = entry.detail ? `  ${entry.detail}` : '';
    console.log(`${time} ${instance.padEnd(4)} ${entry.status.padEnd(13)} ${short(entry.event_id)}${flags}${detail}`);
  };
}

/** Đọc toàn bộ log trong logs/ (dùng cho script verify). */
export function readAllLogs(): LogEntry[] {
  if (!fs.existsSync(LOG_DIR)) return [];
  const entries: LogEntry[] = [];
  for (const name of fs.readdirSync(LOG_DIR).filter((f) => f.endsWith('.log'))) {
    const lines = fs.readFileSync(path.join(LOG_DIR, name), 'utf8').split('\n');
    for (const line of lines) {
      if (line.trim()) entries.push(JSON.parse(line) as LogEntry);
    }
  }
  return entries.sort((a, b) => a.ts.localeCompare(b.ts));
}
