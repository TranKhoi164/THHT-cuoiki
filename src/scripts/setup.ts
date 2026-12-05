// Tạo sẵn topology trước khi demo. Topic exchange bỏ tin nếu chưa có queue nào bind,
// nên queue của 3 subscriber bắt buộc phải tồn tại trước khi publish (quan trọng cho TC6).
// Audit KHÔNG nằm ở đây: nó tự khai báo khi chạy lần đầu (TC7).
import { CORE_SUBSCRIBERS, EVENTS_EXCHANGE, ROUTING_KEY, WORK_DLQ, WORK_QUEUE } from '../common/config';
import { connectWithRetry } from '../common/connection';
import { assertEventsExchange, assertSubscriberQueue, assertWorkQueue, dlqOf } from '../common/topology';

const conn = await connectWithRetry('setup', { maxAttempts: 5 });
const ch = await conn.createChannel();

await assertWorkQueue(ch);
console.log(`(i)  queue ${WORK_QUEUE}  →  DLQ ${WORK_DLQ}`);

await assertEventsExchange(ch);
console.log(`(ii) exchange ${EVENTS_EXCHANGE} (topic)`);
for (const sub of CORE_SUBSCRIBERS) {
  await assertSubscriberQueue(ch, sub.queue, ROUTING_KEY);
  console.log(`     └─ ${ROUTING_KEY} → ${sub.queue}  (DLQ ${dlqOf(sub.queue)})`);
}

await conn.close();
console.log('Topology sẵn sàng. Xem tại http://localhost:15672');
