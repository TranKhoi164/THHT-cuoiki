// Bằng chứng "thêm subscriber mà không sửa publisher" (TC7).
//   --save  : lưu SHA256 của academic-publisher.ts vào evidence/publisher.sha256 (lúc đóng băng)
//   --check : tính lại và so sánh với bản đã lưu
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { ROOT_DIR } from '../common/config';

const PUBLISHER = path.join(ROOT_DIR, 'src', 'publisher', 'academic-publisher.ts');
const SAVED = path.join(ROOT_DIR, 'evidence', 'publisher.sha256');

// Chuẩn hoá xuống dòng để Windows (CRLF) và Mac/Linux (LF) ra cùng một hash
const content = fs.readFileSync(PUBLISHER, 'utf8').replace(/\r\n/g, '\n');
const hash = crypto.createHash('sha256').update(content).digest('hex');
console.log(`SHA256 academic-publisher.ts = ${hash}`);

if (process.argv.includes('--save')) {
  fs.mkdirSync(path.dirname(SAVED), { recursive: true });
  fs.writeFileSync(SAVED, `${hash}  src/publisher/academic-publisher.ts  (đóng băng lúc ${new Date().toISOString()})\n`);
  console.log(`Đã lưu vào ${SAVED}`);
} else if (process.argv.includes('--check')) {
  if (!fs.existsSync(SAVED)) {
    console.error('Chưa có evidence/publisher.sha256. Chạy "npm run hash:save" lúc đóng băng publisher.');
    process.exit(2);
  }
  const saved = fs.readFileSync(SAVED, 'utf8');
  if (saved.startsWith(hash)) {
    console.log(`KHÔNG ĐỔI so với lúc đóng băng: ${saved.trim()}`);
  } else {
    console.log(`ĐÃ BỊ SỬA! Bản lưu: ${saved.trim()}`);
    process.exitCode = 1;
  }
}
