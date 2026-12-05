// Finance Subscriber: ghi công nợ học phí giả lập khi có sinh viên đăng ký.
import fs from 'node:fs';
import path from 'node:path';
import { STATE_DIR, TUITION_PER_CREDIT } from '../common/config';
import type { EnrollmentEvent } from '../common/schema';
import { BaseSubscriber } from './base-subscriber';

const LEDGER = path.join(STATE_DIR, 'finance-sub-ledger.jsonl');

class FinanceSubscriber extends BaseSubscriber {
  constructor() {
    super('finance-sub', 'q.finance.student-enrolled');
    fs.mkdirSync(STATE_DIR, { recursive: true });
  }

  protected async handle(event: EnrollmentEvent) {
    // Idempotent: cùng event_id (vd. publisher gửi lại sau lỗi kết nối) chỉ ghi nợ 1 lần
    if (fs.existsSync(LEDGER) && fs.readFileSync(LEDGER, 'utf8').includes(`"event_id":"${event.event_id}"`)) {
      return `đã ghi nợ ${event.data.student_id} trước đó, bỏ qua bản trùng`;
    }
    const amount = event.data.credits * TUITION_PER_CREDIT;
    const row = { event_id: event.event_id, student_id: event.data.student_id, course_id: event.data.course_id, amount };
    fs.appendFileSync(LEDGER, JSON.stringify(row) + '\n');
    return `ghi nợ ${event.data.student_id} ${amount.toLocaleString('vi-VN')}đ`;
  }
}

new FinanceSubscriber().run();
