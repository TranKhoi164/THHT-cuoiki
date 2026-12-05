// Mọi khai báo exchange/queue đi qua file này để tham số luôn khớp nhau.
// RabbitMQ từ chối (PRECONDITION_FAILED) nếu cùng một queue bị khai báo với tham số khác.
import type { Channel } from 'amqplib';
import { EVENTS_EXCHANGE, SUB_DLX, WORK_DLQ, WORK_DLX, WORK_QUEUE } from './config';

/** Queue bền (durable) kèm Dead Letter Queue: message bị nack(requeue=false) sẽ chuyển sang `dlq`. */
export async function assertQueueWithDlq(ch: Channel, queue: string, dlx: string, dlq: string) {
  await ch.assertExchange(dlx, 'direct', { durable: true });
  await ch.assertQueue(dlq, { durable: true });
  await ch.bindQueue(dlq, dlx, dlq);
  await ch.assertQueue(queue, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': dlx,
      'x-dead-letter-routing-key': dlq,
    },
  });
}

/** Kịch bản (i): finance.enrollment.tasks, DLX finance.dlx → finance.dlq */
export async function assertWorkQueue(ch: Channel) {
  await assertQueueWithDlq(ch, WORK_QUEUE, WORK_DLX, WORK_DLQ);
}

/** Kịch bản (ii): topic exchange academic.events */
export async function assertEventsExchange(ch: Channel) {
  await ch.assertExchange(EVENTS_EXCHANGE, 'topic', { durable: true });
}

export const dlqOf = (queue: string) => `${queue}.dlq`;

/** Kịch bản (ii): queue riêng của 1 subscriber + DLQ riêng + binding vào academic.events */
export async function assertSubscriberQueue(ch: Channel, queue: string, bindingKey: string) {
  await assertEventsExchange(ch);
  await assertQueueWithDlq(ch, queue, SUB_DLX, dlqOf(queue));
  await ch.bindQueue(queue, EVENTS_EXCHANGE, bindingKey);
}
