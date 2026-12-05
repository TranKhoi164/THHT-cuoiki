// Sinh dữ liệu GIẢ LẬP data/students.csv bằng Faker (không dùng dữ liệu cá nhân thật).
// Seed cố định → chạy lại luôn ra cùng một bộ dữ liệu.
import fs from 'node:fs';
import path from 'node:path';
import { fakerVI as faker } from '@faker-js/faker';
import { STUDENTS_CSV } from '../common/config';

const SEED = 2026;
const COUNT = 100;
const SEMESTER = '2026-1';

const COURSES = [
  { course_id: 'INT1434', credits: 3 }, // Tích hợp hệ thống (giả lập)
  { course_id: 'INT1340', credits: 3 },
  { course_id: 'INT1306', credits: 4 },
  { course_id: 'INT1319', credits: 2 },
  { course_id: 'BAS1153', credits: 2 },
];

faker.seed(SEED);

const rows = ['student_id,full_name,course_id,semester,credits'];
for (let i = 1; i <= COUNT; i++) {
  const course = faker.helpers.arrayElement(COURSES);
  // Tên tiếng Việt: họ đứng trước, tên đứng sau
  const fullName = `${faker.person.lastName()} ${faker.person.firstName()}`.replaceAll(',', ' ');
  rows.push([`SV${String(i).padStart(4, '0')}`, fullName, course.course_id, SEMESTER, course.credits].join(','));
}

fs.mkdirSync(path.dirname(STUDENTS_CSV), { recursive: true });
fs.writeFileSync(STUDENTS_CSV, rows.join('\n') + '\n', 'utf8');
console.log(`Đã sinh ${COUNT} bản ghi giả lập vào ${STUDENTS_CSV} (seed=${SEED})`);
