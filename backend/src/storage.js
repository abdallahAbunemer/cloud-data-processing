import { S3Client, GetObjectCommand, PutObjectCommand, ListObjectsV2Command } from '@aws-sdk/client-s3';
import { UploadError } from './validation.js';

const region = () => process.env.AWS_REGION || 'eu-north-1';
let client;
export function bucketName() {
  const name = process.env.DATA_AWS_BUCKET;
  if (!name) throw new UploadError(503, 'Set DATA_AWS_BUCKET in frontend/.env.local.');
  return name;
}
const s3 = () => (client ??= new S3Client({ region: region() }));
export const s3Uri = (key) => 's3://' + bucketName() + '/' + key;
export const validId = (id) =>
  typeof id === 'string' &&
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(id);
export function checkId(id) {
  if (!validId(id)) throw new UploadError(400, 'Invalid dataset or job ID.');
  return id;
}
export async function put(key, body, type = 'application/json') {
  await s3().send(
    new PutObjectCommand({ Bucket: bucketName(), Key: key, Body: body, ContentType: type })
  );
}
export async function get(key) {
  return s3().send(new GetObjectCommand({ Bucket: bucketName(), Key: key }));
}
export async function getJson(key) {
  const object = await get(key);
  return JSON.parse(await object.Body.transformToString());
}
export async function putJson(key, value) {
  await put(key, JSON.stringify(value));
}
export async function list(prefix) {
  const keys = [];
  let token;
  do {
    const page = await s3().send(
      new ListObjectsV2Command({ Bucket: bucketName(), Prefix: prefix, ContinuationToken: token })
    );
    keys.push(...(page.Contents || []).map((item) => item.Key));
    token = page.NextContinuationToken;
  } while (token);
  return keys;
}
export async function readSummary(jobId, part = 'summary') {
  checkId(jobId);
  const keys = await list('results/jobs/' + jobId + '/' + part + '/');
  const key = keys.find((k) => k.split('/').at(-1).startsWith('part-'));
  if (!key) throw new Error('Spark did not save a ' + part + ' file.');
  return getJson(key);
}
export const datasetKey = (id) => 'datasets/' + checkId(id) + '/metadata.json';
export const jobKey = (id) => 'results/history/' + checkId(id) + '.json';
export async function readDataset(id) {
  return getJson(datasetKey(id));
}
