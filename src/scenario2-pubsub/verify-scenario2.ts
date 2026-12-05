// Kiểm chứng kịch bản (ii): ma trận event_id × subscriber.
// Chứng minh: mỗi subscriber nhận được bản sao của mọi sự kiện phát ra SAU khi nó đăng ký.
import { CORE_SUBSCRIBERS } from '../common/config';
import { connectWithRetry } from '../common/connection';
import { dlqOf } from '../common/topology';
import { readAllLogs } from '../common/logger';
import { short } from '../common/cli';

const logs = readAllLogs();
const published = logs.filter((e) => e.consumer === 'publisher' && e.instance === 'pubsub' && e.status === 'PUBLISHED' && e.event_id);
const unroutable = logs.filter((e) => e.consumer === 'publisher' && e.instance === 'pubsub' && e.status === 'UNROUTABLE');

if (published.length === 0) {
  console.log('Không có sự kiện nào trong logs/publisher-pubsub.log. Chạy publisher --mode pubsub trước.');
  process.exit(1);
}

// Subscriber = 3 subscriber bắt buộc + mọi subscriber khác xuất hiện trong log (vd. audit-sub)
const required: string[] = CORE_SUBSCRIBERS.map((s) => s.name);
const seen = logs.filter((e) => e.status === 'STARTED' && e.consumer !== 'finance-worker').map((e) => e.consumer);
const subscribers = [...new Set([...required, ...seen])];
const queueOf = new Map(logs.filter((e) => e.status === 'STARTED' && e.queue).map((e) => [e.consumer, e.queue!]));

// Thời điểm đăng ký = lần STARTED đầu tiên. Event phát trước đó không bắt buộc phải nhận
// (vd. Audit được thêm muộn). Subscriber bắt buộc mà chưa từng chạy → bị đòi đủ mọi event.
const firstStarted = new Map<string, string>();
for (const e of logs) if (e.status === 'STARTED' && !firstStarted.has(e.consumer)) firstStarted.set(e.consumer, e.ts);

const failures: string[] = [];
const col = (s: string) => s.padEnd(18);

console.log('\n=== Ma trận event_id × subscriber ===');
console.log(col('event_id') + subscribers.map(col).join(''));
for (const p of published) {
  const cells = subscribers.map((sub) => {
    const since = firstStarted.get(sub);
    const expected = !since || p.ts >= since;
    const mine = logs.filter((e) => e.consumer === sub && e.event_id === p.event_id);
    const outcome = mine.filter((e) => e.status !== 'RECEIVED').at(-1)?.status;
    if (mine.length === 0) {
      if (expected) failures.push(`${sub} chưa nhận event ${short(p.event_id)}`);
      return expected ? 'THIẾU' : '(chưa đăng ký)';
    }
    return outcome ?? 'RECEIVED';
  });
  console.log(col(short(p.event_id) + (p.bad ? ' (hỏng)' : '')) + cells.map(col).join(''));
}

console.log('\n=== Tổng hợp theo subscriber ===');
for (const sub of subscribers) {
  const mine = logs.filter((e) => e.consumer === sub);
  const got = new Set(mine.filter((e) => e.status === 'RECEIVED').map((e) => e.event_id));
  const since = firstStarted.get(sub);
  const expected = published.filter((p) => !since || p.ts >= since).length;
  const count = (s: string) => mine.filter((e) => e.status === s).length;
  const received = published.filter((p) => got.has(p.event_id)).length;
  console.log(`${sub.padEnd(17)} nhận ${received}/${expected}  ACK=${count('ACK')} FAILED=${count('FAILED')} REJECTED=${count('REJECTED')} redelivered=${mine.filter((e) => e.redelivered && e.status === 'RECEIVED').length}`);
}
if (unroutable.length) console.log(`\nCảnh báo: ${unroutable.length} sự kiện UNROUTABLE (không có queue nào nhận lúc publish).`);

console.log('\n=== Dead Letter Queue của từng subscriber ===');
try {
  const conn = await connectWithRetry('verify', { maxAttempts: 1, quiet: true });
  for (const sub of subscribers) {
    const queue = queueOf.get(sub) ?? CORE_SUBSCRIBERS.find((s) => s.name === sub)?.queue;
    if (!queue) continue;
    const ch = await conn.createChannel(); // checkQueue lỗi sẽ đóng channel, nên mỗi queue 1 channel
    try {
      const q = await ch.checkQueue(queue);
      const dlq = await ch.checkQueue(dlqOf(queue));
      console.log(`${queue.padEnd(34)} chờ=${q.messageCount}  DLQ=${dlq.messageCount}`);
      await ch.close();
    } catch {
      console.log(`${queue.padEnd(34)} (chưa tồn tại)`);
    }
  }
  await conn.close();
} catch (err) {
  console.log(`(bỏ qua – không đọc được broker: ${err instanceof Error ? err.message : err})`);
}

console.log('\n=== KẾT LUẬN ===');
if (failures.length === 0) {
  console.log(`PASS: ${subscribers.length} subscriber đều nhận đủ bản sao của mọi sự kiện phát ra sau khi đăng ký.`);
} else {
  console.log(`FAIL (${failures.length}):`);
  for (const f of failures.slice(0, 20)) console.log(`  - ${f}`);
  if (failures.length > 20) console.log(`  ... và ${failures.length - 20} lỗi khác`);
  process.exitCode = 1;
}
