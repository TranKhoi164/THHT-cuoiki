// Audit Subscriber – subscriber BỔ SUNG SAU (TC7).
// Viết sau khi publisher đã đóng băng: chỉ thêm file này, KHÔNG sửa academic-publisher.ts.
// Nó tự tạo queue riêng q.audit.student-enrolled và bind "student.*" (mọi sự kiện về sinh viên).
import fs from 'node:fs';
import path from 'node:path';
import { STATE_DIR } from '../common/config';
import type { EnrollmentEvent } from '../common/schema';
import { BaseSubscriber } from './base-subscriber';

const TRAIL = path.join(STATE_DIR, 'audit-trail.jsonl');

class AuditSubscriber extends BaseSubscriber {
  constructor() {
    super('audit-sub', 'q.audit.student-enrolled', 'student.*');
    fs.mkdirSync(STATE_DIR, { recursive: true });
  }

  protected async handle(event: EnrollmentEvent, routingKey: string) {
    const row = { audited_at: new Date().toISOString(), routing_key: routingKey, event };
    fs.appendFileSync(TRAIL, JSON.stringify(row) + '\n');
    return `ghi vết ${routingKey} ${event.data.student_id}`;
  }
}

new AuditSubscriber().run();
