// Xoá sạch để chạy lại demo từ đầu: xoá queue/exchange trên broker, xoá logs/ và state/.
import fs from 'node:fs';
import type { Channel, ChannelModel } from 'amqplib';
import { CORE_SUBSCRIBERS, EVENTS_EXCHANGE, LOG_DIR, STATE_DIR, SUB_DLX, WORK_DLQ, WORK_DLX, WORK_QUEUE } from '../common/config';
import { connectWithRetry } from '../common/connection';
import { dlqOf } from '../common/topology';

// Queue của subscriber bổ sung không nằm trong config, liệt kê thêm ở đây để reset sạch.
const EXTRA_SUBSCRIBER_QUEUES = ['q.audit.student-enrolled'];

const subscriberQueues = [...CORE_SUBSCRIBERS.map((s) => s.queue), ...EXTRA_SUBSCRIBER_QUEUES];
const queues = [WORK_QUEUE, WORK_DLQ, ...subscriberQueues, ...subscriberQueues.map(dlqOf)];
const exchanges = [EVENTS_EXCHANGE, WORK_DLX, SUB_DLX];

let conn: ChannelModel | undefined;
try {
  conn = await connectWithRetry('reset', { maxAttempts: 1 });
  // Lỗi của 1 lệnh làm đóng channel → mỗi lệnh dùng 1 channel riêng
  const run = async (label: string, op: (ch: Channel) => Promise<unknown>) => {
    const ch = await conn!.createChannel();
    ch.on('error', () => undefined);
    try {
      await op(ch);
      console.log(`đã xoá ${label}`);
      await ch.close();
    } catch (err) {
      console.log(`bỏ qua ${label}: ${err instanceof Error ? err.message : err}`);
    }
  };
  for (const q of queues) await run(`queue ${q}`, (ch) => ch.deleteQueue(q));
  for (const x of exchanges) await run(`exchange ${x}`, (ch) => ch.deleteExchange(x));
  await conn.close();
} catch (err) {
  console.warn(`Không xoá được trên broker (${err instanceof Error ? err.message : err}). Vẫn xoá file cục bộ.`);
}

for (const dir of [LOG_DIR, STATE_DIR]) {
  fs.rmSync(dir, { recursive: true, force: true });
  console.log(`đã xoá ${dir}`);
}
console.log('Reset xong. Chạy "npm run setup" trước khi demo.');
