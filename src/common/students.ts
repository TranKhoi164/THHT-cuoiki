// Đọc dữ liệu giả lập data/students.csv (sinh bởi npm run gen-data).
import fs from 'node:fs';
import { STUDENTS_CSV } from './config';
import { EnrollmentSchema, type Enrollment } from './schema';

export function loadEnrollments(): Enrollment[] {
  if (!fs.existsSync(STUDENTS_CSV)) {
    console.error(`Chưa có ${STUDENTS_CSV}. Chạy "npm run gen-data" trước.`);
    process.exit(2);
  }
  const [header, ...rows] = fs.readFileSync(STUDENTS_CSV, 'utf8').trim().split(/\r?\n/);
  const columns = header.split(',');
  return rows.map((row) => {
    const values = row.split(',');
    const record = Object.fromEntries(columns.map((c, i) => [c, values[i]]));
    return EnrollmentSchema.parse({ ...record, credits: Number(record.credits) });
  });
}
