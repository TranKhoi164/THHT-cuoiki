// Lớp cơ sở cho mọi subscriber của kịch bản (ii).
// Mỗi subscriber TỰ khai báo queue riêng + binding của mình vào exchange academic.events,
// nên publisher không cần biết có bao nhiêu subscriber.
//
// Tham số dòng lệnh chung:
//   --id S1             : tên instance (mặc định S1)
//   --fail-on SV0003    : cố ý ném lỗi khi gặp sinh viên này (TC8 – lỗi chỉ ảnh hưởng subscriber này)
import { parseArgs } from 'node:util';
import type { ConsumeMessage } from 'amqplib';
import { ROUTING_KEY } from '../common/config';
import { connectWithRetry, exitOnConnectionLoss } from '../common/connection';
import { assertSubscriberQueue } from '../common/topology';
import { parseEvent, type EnrollmentEvent } from '../common/schema';
import { createLogger } from '../common/logger';
import { onShutdown } from '../common/cli';

export abstract class BaseSubscriber {
  protected readonly instance: string;
  private readonly failOn?: string;
  private readonly log: ReturnType<typeof createLogger>;

  constructor(
    readonly name: string,
    readonly queue: string,
    readonly bindingKey: string = ROUTING_KEY,
  ) {
    const { values } = parseArgs({
      options: {
        id: { type: 'string', default: 'S1' },
        'fail-on': { type: 'string' },
      },
    });
    this.instance = values.id;
    this.failOn = values['fail-on'];
    this.log = createLogger(name, this.instance);
  }

  /** Nghiệp vụ riêng của từng subscriber. Trả về mô tả ngắn để ghi log. */
  protected abstract handle(event: EnrollmentEvent, routingKey: string): Promise<string>;

  async start() {
    const conn = await connectWithRetry(this.name);
    const ch = await conn.createChannel();
    await assertSubscriberQueue(ch, this.queue, this.bindingKey);
    await ch.prefetch(1);
    onShutdown(exitOnConnectionLoss(conn, this.name));

    const onMessage = async (msg: ConsumeMessage) => {
      const redelivered = msg.fields.redelivered;
      const parsed = parseEvent(msg.content);
      const eventId = parsed.ok ? parsed.event.event_id : String(msg.properties.messageId ?? 'unknown');
      const base = { queue: this.queue, event_id: eventId, redelivered };
      this.log({ ...base, status: 'RECEIVED' });

      if (!parsed.ok) {
        ch.nack(msg, false, false); // → DLQ riêng của subscriber này
        this.log({ ...base, status: 'REJECTED', detail: parsed.error });
        return;
      }
      try {
        if (this.failOn && parsed.event.data.student_id === this.failOn) {
          throw new Error(`lỗi giả lập khi xử lý ${this.failOn} (--fail-on)`);
        }
        const detail = await this.handle(parsed.event, msg.fields.routingKey);
        ch.ack(msg);
        this.log({ ...base, status: 'ACK', detail });
      } catch (err) {
        // requeue=false: không đưa lại vào queue (tránh lặp vô hạn), message sang DLQ để xem xét sau
        try {
          ch.nack(msg, false, false);
        } catch {
          // channel đã đóng (mất kết nối): broker sẽ tự giao lại message này
        }
        this.log({ ...base, status: 'FAILED', detail: err instanceof Error ? err.message : String(err) });
      }
    };

    await ch.consume(this.queue, (msg) => msg && void onMessage(msg), { noAck: false });
    this.log({ queue: this.queue, status: 'STARTED', detail: `binding "${this.bindingKey}"${this.failOn ? `, fail-on=${this.failOn}` : ''}` });
  }

  run() {
    this.start().catch((err) => {
      console.error(`[${this.name}] DỪNG VÌ LỖI: ${err instanceof Error ? err.message : err}`);
      process.exit(1);
    });
  }
}
