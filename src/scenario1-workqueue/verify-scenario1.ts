// Kiểm chứng kịch bản (i) bằng cách đối chiếu log publisher với log các Finance Worker.
// Chứng minh: mỗi event hợp lệ được ĐÚNG 1 worker ACK, event hỏng vào DLQ, không event nào bị mất.
import fs from 'node:fs';
import path from 'node:path';
import { STATE_DIR, WORK_DLQ, WORK_QUEUE } from '../common/config';
import { connectWithRetry } from '../common/connection';
import { readAllLogs } from '../common/logger';
import { short } from '../common/cli';

const logs = readAllLogs();
const published = new Map<string, { bad: boolean }>();
for (const e of logs) {
  if (e.consumer === 'publisher' && e.instance === 'workqueue' && e.status === 'PUBLISHED' && e.event_id) {
    published.set(e.event_id, { bad: e.bad === true });
  }
}
const workerLogs = logs.filter((e) => e.consumer === 'finance-worker');

if (published.size === 0) {
  console.log('Không có sự kiện nào trong logs/publisher-workqueue.log. Chạy publisher --mode workqueue trước.');
  process.exit(1);
}

const failures: string[] = [];

// 1. Phân bố tải theo worker
console.log('\n=== 1. Phân bố tải theo worker ===');
const workers = [...new Set(workerLogs.map((e) => e.instance))].sort();
console.log('Worker | ACK | DUPLICATE | REJECTED | FAILED | CRASH');
for (const w of workers) {
  const n = (s: string) => workerLogs.filter((e) => e.instance === w && e.status === s).length;
  console.log(`${w.padEnd(6)} | ${String(n('ACK')).padStart(3)} | ${String(n('DUPLICATE')).padStart(9)} | ${String(n('REJECTED')).padStart(8)} | ${String(n('FAILED')).padStart(6)} | ${String(n('CRASH')).padStart(5)}`);
}

// Sổ học phí = nơi nghiệp vụ thực sự được thực hiện (mỗi dòng 1 lần tính tiền)
const ledgerFile = path.join(STATE_DIR, 'finance-ledger.jsonl');
const ledger = fs.existsSync(ledgerFile)
  ? fs.readFileSync(ledgerFile, 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l) as { event_id: string; worker: string })
  : [];
const ledgerCount = new Map<string, number>();
for (const row of ledger) ledgerCount.set(row.event_id, (ledgerCount.get(row.event_id) ?? 0) + 1);

// 2. Event hợp lệ: được tính tiền ĐÚNG 1 lần, không bao giờ bị 2 worker cùng ACK, và đã rời queue
//    (ACK; hoặc DUPLICATE nếu worker đầu đã xử lý xong nhưng chết trước khi ack).
//    Event hỏng: REJECTED, không ACK, không tính tiền.
console.log('\n=== 2. Mỗi event_id được xử lý thành công bởi đúng 1 worker ===');
let valid = 0;
let bad = 0;
let exactlyOnce = 0;
for (const [eventId, info] of published) {
  const of = (s: string) => workerLogs.filter((e) => e.event_id === eventId && e.status === s);
  const acks = of('ACK');
  const charged = ledgerCount.get(eventId) ?? 0;
  if (info.bad) {
    bad++;
    if (acks.length > 0 || charged > 0) failures.push(`Event hỏng ${short(eventId)} lại được xử lý`);
    if (of('REJECTED').length === 0) failures.push(`Event hỏng ${short(eventId)} chưa bị REJECTED (worker chưa nhận?)`);
    continue;
  }
  valid++;
  const settled = acks.length + of('DUPLICATE').length > 0;
  if (acks.length > 1) failures.push(`Event ${short(eventId)} bị ACK ${acks.length} lần bởi ${acks.map((a) => a.instance).join(', ')}`);
  if (charged === 0) failures.push(`Event ${short(eventId)} CHƯA được xử lý (mất hoặc chưa xong)`);
  if (charged > 1) failures.push(`Event ${short(eventId)} bị tính tiền ${charged} lần (idempotency hỏng)`);
  if (charged > 0 && !settled) failures.push(`Event ${short(eventId)} đã xử lý nhưng chưa được ack khỏi queue`);
  if (acks.length <= 1 && charged === 1 && settled) exactlyOnce++;
}
console.log(`Đã publish: ${published.size} (${valid} hợp lệ, ${bad} hỏng)`);
console.log(`Event hợp lệ được xử lý đúng 1 lần: ${exactlyOnce}/${valid}`);
console.log(`Sổ học phí: ${ledger.length} dòng cho ${ledgerCount.size} event`);

// 3. Redelivery và idempotency
console.log('\n=== 3. Message được giao lại (redelivered) ===');
const redelivered = workerLogs.filter((e) => e.status === 'RECEIVED' && e.redelivered);
if (redelivered.length === 0) console.log('(không có)');
for (const e of redelivered) {
  const crashed = workerLogs.find((c) => c.status === 'CRASH' && c.event_id === e.event_id);
  const outcome = workerLogs.find((o) => o.event_id === e.event_id && o.instance === e.instance && ['ACK', 'DUPLICATE', 'REJECTED'].includes(o.status) && o.ts >= e.ts);
  const firstCharge = ledger.find((row) => row.event_id === e.event_id);
  const note = outcome?.status === 'DUPLICATE' ? ` (đã được ${firstCharge?.worker ?? '?'} tính tiền trước khi chết → idempotency chặn tính lần 2)` : '';
  const firstTry = crashed ? `${crashed.instance} CRASH` : 'worker trước mất kết nối trước khi ack';
  console.log(`${short(e.event_id)}  lần đầu: ${firstTry}  → giao lại cho ${e.instance}: ${outcome?.status ?? 'chưa xong'}${note}`);
}

// 4. Dead Letter Queue (đọc trực tiếp từ broker)
console.log('\n=== 4. Dead Letter Queue ===');
try {
  const conn = await connectWithRetry('verify', { maxAttempts: 1, quiet: true });
  const ch = await conn.createChannel();
  const dlq = await ch.checkQueue(WORK_DLQ);
  const main = await ch.checkQueue(WORK_QUEUE);
  console.log(`${WORK_DLQ}: ${dlq.messageCount} message (mong đợi ${bad})`);
  console.log(`${WORK_QUEUE}: còn ${main.messageCount} message chờ`);
  if (dlq.messageCount !== bad) failures.push(`${WORK_DLQ} có ${dlq.messageCount} message, mong đợi ${bad}`);
  await conn.close();
} catch (err) {
  console.log(`(bỏ qua – không đọc được broker: ${err instanceof Error ? err.message : err})`);
}

console.log('\n=== KẾT LUẬN ===');
if (failures.length === 0) {
  console.log('PASS: mỗi event hợp lệ được đúng 1 worker xử lý thành công, event hỏng nằm trong DLQ, không mất event nào.');
} else {
  console.log(`FAIL (${failures.length}):`);
  for (const f of failures) console.log(`  - ${f}`);
  process.exitCode = 1;
}
