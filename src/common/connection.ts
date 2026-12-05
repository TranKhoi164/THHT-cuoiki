// Kết nối RabbitMQ có thử lại. amqplib không tự kết nối lại nếu không bật recovery,
// nên nhóm tự viết vòng thử lại cho dễ đọc và dễ giải thích.
import { connect, type ChannelModel } from 'amqplib';
import { AMQP_URL, AMQP_URL_SAFE } from './config';
import { sleep } from './cli';

/** Lỗi ECONNREFUSED của Node có message rỗng → lấy mã lỗi cho dễ đọc. */
export function describeError(err: unknown): string {
  if (!(err instanceof Error)) return String(err);
  const code = (err as NodeJS.ErrnoException).code;
  return err.message || code || err.name;
}

/**
 * Consumer (worker/subscriber) không tự kết nối lại: khi mất kết nối thì báo rõ ràng rồi thoát.
 * Message chưa ack vẫn an toàn trong queue và sẽ được giao lại khi chạy lại consumer.
 */
export function exitOnConnectionLoss(conn: ChannelModel, label: string) {
  let closingOnPurpose = false;
  conn.on('close', () => {
    if (closingOnPurpose) return;
    console.error(`[${label}] MẤT KẾT NỐI RabbitMQ → thoát. Message chưa ack sẽ được giao lại khi chạy lại consumer.`);
    process.exit(1);
  });
  return () => {
    closingOnPurpose = true;
    return conn.close();
  };
}

export interface RetryOptions {
  maxAttempts?: number;
  delayMs?: number;
  quiet?: boolean;
}

export async function connectWithRetry(label: string, opts: RetryOptions = {}): Promise<ChannelModel> {
  const { maxAttempts = 30, delayMs = 2000, quiet = false } = opts;
  for (let attempt = 1; ; attempt++) {
    try {
      const conn = await connect(AMQP_URL);
      // Không có listener 'error' thì lỗi kết nối sẽ làm sập tiến trình mà không rõ lý do.
      conn.on('error', (err) => console.error(`[${label}] Lỗi kết nối: ${err.message}`));
      if (!quiet) console.log(`[${label}] Đã kết nối ${AMQP_URL_SAFE}`);
      return conn;
    } catch (err) {
      const message = describeError(err);
      if (attempt >= maxAttempts) {
        throw new Error(`[${label}] Không kết nối được RabbitMQ sau ${attempt} lần thử (${message})`);
      }
      if (!quiet) console.warn(`[${label}] Kết nối thất bại lần ${attempt}/${maxAttempts}: ${message}. Thử lại sau ${delayMs} ms`);
      await sleep(delayMs);
    }
  }
}
