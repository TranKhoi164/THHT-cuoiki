// Academic Publisher: phát sự kiện student.enrolled.
//   --mode workqueue : gửi thẳng vào queue finance.enrollment.tasks (kịch bản i)
//   --mode pubsub    : publish lên exchange academic.events, routing key student.enrolled (kịch bản ii)
//   --count N        : số sự kiện hợp lệ (mặc định 10)
//   --bad N          : chèn thêm N sự kiện hỏng (thiếu student_id) để test DLQ
//   --delay ms       : nghỉ giữa 2 lần gửi (mặc định 100)
//
// Publisher CHỈ biết exchange + routing key (hoặc tên work queue). Nó không biết có bao nhiêu
// subscriber, nên thêm subscriber mới không cần sửa file này.
import { parseArgs } from 'node:util';
import type { ChannelModel, ConfirmChannel, Options } from 'amqplib';
import { EVENT_TYPE, EVENTS_EXCHANGE, ROUTING_KEY, WORK_QUEUE } from '../common/config';
import { connectWithRetry, describeError } from '../common/connection';
import { assertEventsExchange, assertWorkQueue } from '../common/topology';
import { buildBadEvent, buildEvent } from '../common/schema';
import { createLogger } from '../common/logger';
import { loadEnrollments } from '../common/students';
import { sleep, toInt } from '../common/cli';

const { values } = parseArgs({
  options: {
    mode: { type: 'string' },
    count: { type: 'string' },
    bad: { type: 'string' },
    delay: { type: 'string' },
  },
});

const mode = values.mode;
if (mode !== 'workqueue' && mode !== 'pubsub') {
  console.error('Cách dùng: npm run publish -- --mode workqueue|pubsub [--count 10] [--bad 0] [--delay 100]');
  process.exit(2);
}
const count = toInt(values.count, 'count', 10);
const badCount = toInt(values.bad, 'bad', 0);
const delayMs = toInt(values.delay, 'delay', 100);

const log = createLogger('publisher', mode);

interface OutgoingMessage {
  eventId: string;
  body: Buffer;
  bad: boolean;
}

/** Danh sách message cần gửi; message hỏng được rải đều vào giữa các message hợp lệ. */
function buildMessages(): OutgoingMessage[] {
  const enrollments = loadEnrollments();
  const messages: OutgoingMessage[] = [];
  for (let i = 0; i < count; i++) {
    const event = buildEvent(enrollments[i % enrollments.length]);
    messages.push({ eventId: event.event_id, body: Buffer.from(JSON.stringify(event)), bad: false });
  }
  for (let j = 0; j < badCount; j++) {
    const event = buildBadEvent(enrollments[j % enrollments.length]);
    const position = Math.floor(((j + 1) * messages.length) / (badCount + 1));
    messages.splice(position, 0, { eventId: String(event.event_id), body: Buffer.from(JSON.stringify(event)), bad: true });
  }
  return messages;
}

let conn: ChannelModel | undefined;
let ch: ConfirmChannel | undefined;
const returned = new Set<string>(); // event_id bị broker trả về vì không có queue nào nhận

async function open() {
  conn = await connectWithRetry('publisher');
  ch = await conn.createConfirmChannel();
  ch.on('error', (err) => console.error(`[publisher] Lỗi channel: ${err.message}`));
  // mandatory=true: message không vào được queue nào sẽ bị trả về qua sự kiện 'return'
  ch.on('return', (msg) => returned.add(String(msg.properties.messageId)));
  if (mode === 'workqueue') await assertWorkQueue(ch);
  else await assertEventsExchange(ch);
}

async function closeQuietly() {
  await conn?.close().catch(() => undefined);
  conn = undefined;
  ch = undefined;
}

/** Gửi 1 message và chờ broker xác nhận (publisher confirm). */
function publishOne(msg: OutgoingMessage): Promise<void> {
  return new Promise((resolve, reject) => {
    if (!ch) return reject(new Error('Chưa có channel'));
    const props: Options.Publish = {
      messageId: msg.eventId,
      contentType: 'application/json',
      persistent: true,
      timestamp: Math.floor(Date.now() / 1000),
      type: EVENT_TYPE,
    };
    const onConfirm = (err: unknown) => (err ? reject(err instanceof Error ? err : new Error(String(err))) : resolve());
    try {
      if (mode === 'workqueue') ch.sendToQueue(WORK_QUEUE, msg.body, props, onConfirm);
      else ch.publish(EVENTS_EXCHANGE, ROUTING_KEY, msg.body, { ...props, mandatory: true }, onConfirm);
    } catch (err) {
      reject(err instanceof Error ? err : new Error(String(err))); // channel đã đóng
    }
  });
}

async function main() {
  const messages = buildMessages();
  const target = mode === 'workqueue' ? `queue ${WORK_QUEUE}` : `exchange ${EVENTS_EXCHANGE} (routing key ${ROUTING_KEY})`;
  console.log(`[publisher] Gửi ${messages.length} sự kiện (${count} hợp lệ, ${badCount} hỏng) → ${target}`);
  await open();

  let published = 0;
  let unroutable = 0;
  for (const msg of messages) {
    // Lỗi kết nối → kết nối lại và gửi lại CHÍNH message này (cùng event_id).
    // Có thể sinh bản trùng nếu broker đã nhận nhưng xác nhận bị mất → phía nhận phải idempotent.
    for (;;) {
      try {
        await publishOne(msg);
        break;
      } catch (err) {
        const reason = describeError(err);
        log({ event_id: msg.eventId, status: 'PUBLISH_RETRY', bad: msg.bad || undefined, detail: reason });
        await closeQuietly();
        await sleep(1000);
        await open();
      }
    }
    if (returned.has(msg.eventId)) {
      unroutable++;
      log({ event_id: msg.eventId, status: 'UNROUTABLE', bad: msg.bad || undefined, detail: 'không có queue nào bind – chạy npm run setup?' });
    } else {
      published++;
      log({ event_id: msg.eventId, status: 'PUBLISHED', bad: msg.bad || undefined, detail: msg.bad ? 'message hỏng (thiếu student_id)' : undefined });
    }
    if (delayMs > 0) await sleep(delayMs);
  }

  await closeQuietly();
  console.log(`[publisher] Xong: ${published} đã xác nhận, ${unroutable} không có queue nhận`);
}

main().catch(async (err) => {
  console.error(`[publisher] DỪNG VÌ LỖI: ${err instanceof Error ? err.message : err}`);
  await closeQuietly();
  process.exit(1);
});
