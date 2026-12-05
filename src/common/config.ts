// Hằng số dùng chung cho cả nhóm. Mọi tên exchange/queue chỉ được khai báo ở đây.
import path from 'node:path';
import { config as loadEnv } from 'dotenv';

export const ROOT_DIR = path.resolve(import.meta.dirname, '..', '..');
loadEnv({ path: path.join(ROOT_DIR, '.env'), quiet: true });

export const LOG_DIR = path.join(ROOT_DIR, 'logs');
export const STATE_DIR = path.join(ROOT_DIR, 'state');
export const STUDENTS_CSV = path.join(ROOT_DIR, 'data', 'students.csv');

// Kết nối RabbitMQ
const host = process.env.RABBITMQ_HOST ?? 'localhost';
const port = process.env.RABBITMQ_PORT ?? '5672';
const user = process.env.RABBITMQ_USER ?? 'thht';
const pass = process.env.RABBITMQ_PASS ?? 'thht123';
export const AMQP_URL = `amqp://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${host}:${port}`;
export const AMQP_URL_SAFE = `amqp://${user}:***@${host}:${port}`;

// Sự kiện
export const EVENT_TYPE = 'student.enrolled';
export const EVENT_SOURCE = 'academic';
export const ROUTING_KEY = 'student.enrolled';

// Kịch bản (i) – Work Queue
export const WORK_QUEUE = 'finance.enrollment.tasks';
export const WORK_DLX = 'finance.dlx';
export const WORK_DLQ = 'finance.dlq';

// Kịch bản (ii) – Publish/Subscribe
export const EVENTS_EXCHANGE = 'academic.events';
export const SUB_DLX = 'academic.dlx';

/** 3 subscriber bắt buộc theo đề. Subscriber bổ sung (Audit) KHÔNG nằm ở đây. */
export const CORE_SUBSCRIBERS = [
  { name: 'finance-sub', queue: 'q.finance.student-enrolled' },
  { name: 'notification-sub', queue: 'q.notification.student-enrolled' },
  { name: 'analytics-sub', queue: 'q.analytics.student-enrolled' },
] as const;

// Nghiệp vụ giả lập
export const TUITION_PER_CREDIT = 550_000; // VND / tín chỉ
