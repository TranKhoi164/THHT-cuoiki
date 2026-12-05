// Finance Worker – kịch bản (i): nhiều worker cùng tiêu thụ 1 queue (Competing Consumers).
//   --id W1                    : tên worker (bắt buộc)
//   --crash-after K            : cố ý thoát ở message thứ K mà KHÔNG ack (test redelivery)
//   --crash-stage before|after : before = thoát trước khi xử lý; after = xử lý xong rồi mới thoát
//
// prefetch(1): mỗi worker chỉ giữ tối đa 1 message chưa ack → RabbitMQ chia việc cho worker đang rảnh.
// Ack thủ công: message chỉ bị xoá khỏi queue khi worker ack. Worker chết trước khi ack
// → RabbitMQ giao lại message cho worker khác (redelivered=true).
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs } from 'node:util';
import type { ConsumeMessage } from 'amqplib';
import { STATE_DIR, TUITION_PER_CREDIT, WORK_QUEUE } from '../common/config';
import { connectWithRetry, describeError, exitOnConnectionLoss } from '../common/connection';
import { assertWorkQueue } from '../common/topology';
import { parseEvent, type EnrollmentEvent } from '../common/schema';
import { createLogger } from '../common/logger';
import { onShutdown, randomInt, sleep, toInt } from '../common/cli';

const { values } = parseArgs({
  options: {
    id: { type: 'string' },
    'crash-after': { type: 'string' },
    'crash-stage': { type: 'string', default: 'before' },
  },
});

const workerId = values.id;
if (!workerId) {
  console.error('Cách dùng: npm run worker -- --id W1 [--crash-after K] [--crash-stage before|after]');
  process.exit(2);
}
const crashAfter = toInt(values['crash-after'], 'crash-after', 0);
const crashStage = values['crash-stage'];
if (crashStage !== 'before' && crashStage !== 'after') {
  console.error('--crash-stage chỉ nhận before hoặc after');
  process.exit(2);
}

const log = createLogger('finance-worker', workerId);

// Sổ học phí dùng chung cho mọi worker. Mỗi dòng 1 event → đồng thời là kho idempotency:
// event_id đã có trong sổ nghĩa là đã xử lý, bản giao lại sẽ bị bỏ qua.
const LEDGER = path.join(STATE_DIR, 'finance-ledger.jsonl');
fs.mkdirSync(STATE_DIR, { recursive: true });

function alreadyProcessed(eventId: string): boolean {
  if (!fs.existsSync(LEDGER)) return false;
  return fs.readFileSync(LEDGER, 'utf8').includes(`"event_id":"${eventId}"`);
}

/** Nghiệp vụ giả lập: tính học phí = số tín chỉ × đơn giá, ghi vào sổ. */
async function chargeTuition(event: EnrollmentEvent): Promise<number> {
  await sleep(randomInt(500, 2000)); // giả lập thời gian xử lý
  const amount = event.data.credits * TUITION_PER_CREDIT;
  const line = { event_id: event.event_id, student_id: event.data.student_id, course_id: event.data.course_id, amount, worker: workerId };
  fs.appendFileSync(LEDGER, JSON.stringify(line) + '\n');
  return amount;
}

function crash(eventId: string, reason: string): never {
  log({ queue: WORK_QUEUE, event_id: eventId, status: 'CRASH', detail: reason });
  process.exit(1); // thoát đột ngột, không ack, không đóng kết nối gọn
}

async function main() {
  const conn = await connectWithRetry(`finance-worker ${workerId}`);
  const ch = await conn.createChannel();
  await assertWorkQueue(ch);
  await ch.prefetch(1);
  onShutdown(exitOnConnectionLoss(conn, `finance-worker ${workerId}`));

  let received = 0;

  const handle = async (msg: ConsumeMessage) => {
    received++;
    const redelivered = msg.fields.redelivered;
    const parsed = parseEvent(msg.content);
    const eventId = parsed.ok ? parsed.event.event_id : String(msg.properties.messageId ?? 'unknown');
    log({ queue: WORK_QUEUE, event_id: eventId, status: 'RECEIVED', redelivered });

    if (!parsed.ok) {
      ch.nack(msg, false, false); // requeue=false → sang finance.dlq
      log({ queue: WORK_QUEUE, event_id: eventId, status: 'REJECTED', redelivered, detail: parsed.error });
      return;
    }

    const shouldCrash = crashAfter > 0 && received === crashAfter;
    if (shouldCrash && crashStage === 'before') crash(eventId, `crash trước khi xử lý (message thứ ${received})`);

    if (alreadyProcessed(eventId)) {
      ch.ack(msg);
      log({ queue: WORK_QUEUE, event_id: eventId, status: 'DUPLICATE', redelivered, detail: 'đã có trong sổ học phí, bỏ qua' });
      return;
    }

    const amount = await chargeTuition(parsed.event);
    if (shouldCrash && crashStage === 'after') crash(eventId, `crash sau khi xử lý, trước khi ack (message thứ ${received})`);

    ch.ack(msg);
    log({ queue: WORK_QUEUE, event_id: eventId, status: 'ACK', redelivered, detail: `${parsed.event.data.student_id} học phí=${amount.toLocaleString('vi-VN')}đ` });
  };

  await ch.consume(
    WORK_QUEUE,
    (msg) => {
      if (!msg) return; // consumer bị broker huỷ
      handle(msg).catch((err) => {
        try {
          ch.nack(msg, false, false);
        } catch {
          // channel đã đóng (mất kết nối): broker sẽ tự giao lại message này
        }
        log({ queue: WORK_QUEUE, event_id: String(msg.properties.messageId), status: 'FAILED', detail: describeError(err) });
      });
    },
    { noAck: false },
  );
  log({ queue: WORK_QUEUE, status: 'STARTED', detail: `prefetch=1${crashAfter ? `, crash-after=${crashAfter} (${crashStage})` : ''}` });
}

main().catch((err) => {
  console.error(`[finance-worker ${workerId}] DỪNG VÌ LỖI: ${err instanceof Error ? err.message : err}`);
  process.exit(1);
});
