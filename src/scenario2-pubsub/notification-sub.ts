// Notification Subscriber: "gửi email" xác nhận đăng ký (giả lập – chỉ in ra màn hình và ghi log).
import type { EnrollmentEvent } from '../common/schema';
import { sleep } from '../common/cli';
import { BaseSubscriber } from './base-subscriber';

class NotificationSubscriber extends BaseSubscriber {
  constructor() {
    super('notification-sub', 'q.notification.student-enrolled');
  }

  protected async handle(event: EnrollmentEvent) {
    await sleep(200); // giả lập thời gian gọi dịch vụ email
    const to = `${event.data.student_id.toLowerCase()}@student.example.test`;
    return `email → ${to}: "${event.data.full_name} đã đăng ký ${event.data.course_id}"`;
  }
}

new NotificationSubscriber().run();
