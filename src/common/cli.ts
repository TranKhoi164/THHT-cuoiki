// Tiện ích nhỏ dùng chung cho các script chạy dòng lệnh.

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export const randomInt = (min: number, max: number) => min + Math.floor(Math.random() * (max - min + 1));

/** Đổi tham số dòng lệnh sang số nguyên không âm, báo lỗi rõ ràng nếu sai. */
export function toInt(value: string | undefined, name: string, fallback: number): number {
  if (value === undefined) return fallback;
  const n = Number(value);
  if (!Number.isInteger(n) || n < 0) {
    console.error(`Tham số --${name} phải là số nguyên >= 0, nhận được "${value}"`);
    process.exit(2);
  }
  return n;
}

/** Ctrl+C: đóng kết nối gọn gàng rồi thoát. */
export function onShutdown(cleanup: () => Promise<unknown>) {
  let closing = false;
  const handler = async () => {
    if (closing) return;
    closing = true;
    await cleanup().catch(() => undefined);
    process.exit(0);
  };
  process.on('SIGINT', handler);
  process.on('SIGTERM', handler);
}

export const short = (id: string | undefined) => (id ? id.slice(0, 8) : '--------');
