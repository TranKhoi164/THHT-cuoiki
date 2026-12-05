// Analytics Subscriber: cộng dồn số lượt đăng ký theo học kỳ / môn học, lưu vào state/analytics.json.
import fs from 'node:fs';
import path from 'node:path';
import { STATE_DIR } from '../common/config';
import type { EnrollmentEvent } from '../common/schema';
import { BaseSubscriber } from './base-subscriber';

const STATS_FILE = path.join(STATE_DIR, 'analytics.json');

interface Stats {
  total: number;
  bySemester: Record<string, Record<string, number>>;
  countedEventIds: string[]; // để không đếm trùng khi message bị giao lại
}

function loadStats(): Stats {
  if (!fs.existsSync(STATS_FILE)) return { total: 0, bySemester: {}, countedEventIds: [] };
  return JSON.parse(fs.readFileSync(STATS_FILE, 'utf8')) as Stats;
}

class AnalyticsSubscriber extends BaseSubscriber {
  constructor() {
    super('analytics-sub', 'q.analytics.student-enrolled');
    fs.mkdirSync(STATE_DIR, { recursive: true });
  }

  protected async handle(event: EnrollmentEvent) {
    const stats = loadStats();
    const { semester, course_id } = event.data;
    if (stats.countedEventIds.includes(event.event_id)) return 'đã đếm trước đó, bỏ qua';

    stats.total++;
    stats.bySemester[semester] ??= {};
    stats.bySemester[semester][course_id] = (stats.bySemester[semester][course_id] ?? 0) + 1;
    stats.countedEventIds.push(event.event_id);
    fs.writeFileSync(STATS_FILE, JSON.stringify(stats, null, 2));
    return `${semester}/${course_id} = ${stats.bySemester[semester][course_id]}, tổng = ${stats.total}`;
  }
}

new AnalyticsSubscriber().run();
