// Generate repeatable synthetic sales data.
import { createWriteStream, mkdirSync } from 'node:fs';
import { once } from 'node:events';
const count = Number(process.argv[2] || 3000000);
if (!Number.isInteger(count) || count < 10000 || count > 4000000)
  throw Error('Select 10000–4000000 rows.');
mkdirSync('sample-datasets/large', { recursive: true });
const path = 'sample-datasets/large/benchmark-sales.csv';
const out = createWriteStream(path);
out.write('order_id,region,units,price,revenue,date\n');
let seed = 872341;
function random() {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  return seed / 4294967296;
}
for (let i = 1; i <= count; i++) {
  const region = 'R' + String(Math.floor(random() * 200)).padStart(3, '0');
  const units = 1 + Math.floor(random() * 50),
    price = 5 + Math.floor(random() * 495);
  const revenue = units * price + Math.floor(random() * 10);
  const date =
    '2025-' +
    String(1 + Math.floor(random() * 12)).padStart(2, '0') +
    '-' +
    String(1 + Math.floor(random() * 28)).padStart(2, '0');
  if (!out.write([i, region, units, price, revenue, date].join(',') + '\n')) await once(out, 'drain');
}
out.end();
await once(out, 'finish');
console.log('Generated', count, 'rows:', path, '(seed 872341; synthetic data)');
