// Hợp đồng thông điệp student.enrolled (mục 3 của plan) + kiểm tra lúc chạy bằng zod.
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { EVENT_SOURCE, EVENT_TYPE } from './config';

export const EnrollmentSchema = z.object({
  student_id: z.string().min(1),
  full_name: z.string().min(1),
  course_id: z.string().min(1),
  semester: z.string().min(1),
  credits: z.number().int().positive(),
});

export const EnrollmentEventSchema = z.object({
  event_id: z.uuid(),
  event_type: z.literal(EVENT_TYPE),
  occurred_at: z.iso.datetime(),
  source: z.literal(EVENT_SOURCE),
  data: EnrollmentSchema,
});

export type Enrollment = z.infer<typeof EnrollmentSchema>;
export type EnrollmentEvent = z.infer<typeof EnrollmentEventSchema>;

/** Tạo sự kiện hợp lệ với event_id mới. */
export function buildEvent(data: Enrollment): EnrollmentEvent {
  return EnrollmentEventSchema.parse({
    event_id: randomUUID(),
    event_type: EVENT_TYPE,
    occurred_at: new Date().toISOString(),
    source: EVENT_SOURCE,
    data,
  });
}

/**
 * Tạo sự kiện HỎNG (thiếu student_id) để test DLQ.
 * Cố ý không đi qua buildEvent/zod, vì zod sẽ chặn message hỏng ngay từ phía publisher.
 */
export function buildBadEvent(data: Enrollment): Record<string, unknown> {
  const { student_id: _removed, ...rest } = data;
  return {
    event_id: randomUUID(),
    event_type: EVENT_TYPE,
    occurred_at: new Date().toISOString(),
    source: EVENT_SOURCE,
    data: rest,
  };
}

export type ParseResult = { ok: true; event: EnrollmentEvent } | { ok: false; error: string };

/** Đọc message từ RabbitMQ: JSON hỏng hoặc sai hợp đồng đều trả về ok=false. */
export function parseEvent(content: Buffer): ParseResult {
  let json: unknown;
  try {
    json = JSON.parse(content.toString('utf8'));
  } catch {
    return { ok: false, error: 'JSON không hợp lệ' };
  }
  const result = EnrollmentEventSchema.safeParse(json);
  if (result.success) return { ok: true, event: result.data };
  const error = result.error.issues.map((i) => `${i.path.join('.') || '(root)'}: ${i.message}`).join('; ');
  return { ok: false, error };
}
