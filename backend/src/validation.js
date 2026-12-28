import { csvRecords } from './processing/records.js';

export class UploadError extends Error {
  constructor(status_code, message) {
    super(message);
    this.statusCode = status_code;
  }
}

export async function validateDataset(file) {
  if (!(file instanceof File)) throw new UploadError(400, 'Choose a CSV, JSON or Parquet file.');
  const format = /\.(csv|json|parquet)$/i.exec(file.name)?.[1].toLowerCase();
  if (!format) throw new UploadError(415, 'Use a .csv, .json or .parquet file.');
  if (file.name.length > 255 || /[\x00-\x1f\x7f/\\]/.test(file.name))
    throw new UploadError(400, 'Use a valid file name.');
  if (!file.size || file.size > 256 * 1024 * 1024)
    throw new UploadError(400, 'Choose a nonempty file of at most 256 MiB.');
  const bytes = await file.arrayBuffer();
  if (format === 'parquet') {
    const b = Buffer.from(bytes);
    if (b.length < 12 || b.subarray(0, 4).toString() !== 'PAR1' || b.subarray(-4).toString() !== 'PAR1')
      throw new UploadError(400, 'Invalid Parquet file signature.');
    return { format }; // Spark also validates the file contents.
  }
  let value;
  try {
    value = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  } catch {
    throw new UploadError(400, 'Use a valid UTF-8 text file.');
  }
  if (!value.trim() || value.includes('\0'))
    throw new UploadError(400, 'The dataset contains no valid text.');
  if (format === 'csv') {
    const records = csvRecords(value);
    const header = records.next().value?.map((x) => x.trim());
    if (
      !header?.length ||
      header.some((x) => !x) ||
      new Set(header.map((x) => x.toLowerCase())).size !== header.length
    )
      throw new UploadError(400, 'Use nonempty, unique CSV column names.');
    let count = 0;
    for (const row of records) {
      if (row.some((x) => /[\r\n]/.test(x)))
        throw new UploadError(400, 'Use CSV without embedded line breaks, or upload JSON/Parquet.');
      if (row.length !== header.length)
        throw new UploadError(400, 'Each CSV row must have the same number of fields as the header.');
      count++;
    }
    if (!count) throw new UploadError(400, 'CSV must contain at least one data row.');
  } else {
    let data;
    try {
      data = JSON.parse(value);
    } catch {
      throw new UploadError(400, 'Invalid JSON. Use a JSON object or array of records.');
    }
    const rows = Array.isArray(data) ? data : [data];
    if (
      !rows.length ||
      rows.some(
        (row) => !row || typeof row !== 'object' || Array.isArray(row) || !Object.keys(row).length
      )
    )
      throw new UploadError(400, 'JSON must contain nonempty object records.');
  }
  return { format };
}

export async function readUploadForm(request) {
  const content_type = request.headers.get('content-type') ?? '';
  if (!/^multipart\/form-data(?:\s*;|$)/i.test(content_type)) {
    throw new UploadError(415, 'Send the file as multipart form data.');
  }
  if (request.body == null) {
    throw new UploadError(400, 'Choose a file to submit.');
  }

  return request.formData().catch(() => {
    throw new UploadError(400, 'The upload could not be read. Choose the file and try again.');
  });
}

export async function readDatasetOperation(request) {
  const form = await readUploadForm(request);
  const files = form.getAll('file');
  const dataset_ids = form.getAll('datasetId');
  const operations = form.getAll('operation');
  if (
    files.length + dataset_ids.length !== 1 ||
    operations.length !== 1 ||
    [...form.keys()].length !== 2
  ) {
    throw new UploadError(400, 'Send one file or saved dataset ID and one operation.');
  }
  const [dataset_id] = dataset_ids;
  if (dataset_ids.length && (typeof dataset_id !== 'string' || !dataset_id)) {
    throw new UploadError(400, 'Use a valid saved dataset ID.');
  }

  const operation_text = operations[0];
  if (typeof operation_text !== 'string') {
    throw new UploadError(400, 'Send the operation options as JSON text.');
  }
  const operation = JSON.parse(operation_text);
  if (!operation || typeof operation !== 'object' || Array.isArray(operation)) {
    throw new UploadError(400, 'Send a JSON object for the operation options.');
  }
  if (operation.engine !== undefined && operation.engine !== 'spark') {
    throw new UploadError(400, 'Only Apache Spark is supported.');
  }
  return { file: files[0], datasetId: dataset_id, operation };
}

export const operation_names = {
  filter: 'Filter rows',
  sort: 'Sort rows',
  clean: 'Clean rows',
  stats: 'Statistics and distribution',
  regression: 'Linear regression',
  clustering: 'K-means clustering',
  feature_analysis: 'Feature analysis',
  time_aggregation: 'Time-based aggregation',
};

function is_valid_filter(operator, value) {
  if (operator === 'missing') {
    return true;
  }
  if (operator === 'contains') {
    return typeof value === 'string' && value.length > 0;
  }
  if (operator === 'gt' || operator === 'lt') {
    return Number.isFinite(value);
  }
  return (
    operator === 'eq' &&
    (typeof value === 'string' || typeof value === 'boolean' || Number.isFinite(value))
  );
}

export function validate_operation_options(operation) {
  const { kind, column, value, operator, direction, dropMissing: drop_missing, deduplicate } = operation;
  if (kind === 'filter' && typeof column === 'string' && is_valid_filter(operator, value)) {
    return { kind, column, operator, value };
  }
  if (kind === 'sort' && typeof column === 'string' && ['asc', 'desc'].includes(direction)) {
    return { kind, column, direction };
  }
  if (
    kind === 'clean' &&
    typeof drop_missing === 'boolean' &&
    typeof deduplicate === 'boolean' &&
    (drop_missing || deduplicate)
  ) {
    return { kind, dropMissing: drop_missing, deduplicate };
  }
  if (kind === 'stats' && typeof column === 'string') {
    return { kind, column };
  }
  if (
    kind === 'regression' &&
    typeof operation.target === 'string' &&
    Array.isArray(operation.features) &&
    operation.features.length > 0 &&
    operation.features.every((name) => typeof name === 'string') &&
    operation.features.includes(operation.target) === false &&
    new Set(operation.features).size === operation.features.length
  ) {
    return { kind: 'regression', target: operation.target, features: operation.features };
  }
  if (
    kind === 'clustering' &&
    Array.isArray(operation.features) &&
    operation.features.length > 0 &&
    operation.features.every((name) => typeof name === 'string') &&
    new Set(operation.features).size === operation.features.length &&
    Number.isInteger(operation.k) &&
    operation.k >= 2 &&
    operation.k <= 10
  ) {
    return { kind: 'clustering', features: operation.features, k: operation.k };
  }
  if (
    kind === 'feature_analysis' &&
    typeof operation.target === 'string' &&
    Array.isArray(operation.features) &&
    operation.features.length > 0 &&
    operation.features.length <= 8 &&
    operation.features.every((name) => typeof name === 'string') &&
    !operation.features.includes(operation.target) &&
    new Set(operation.features).size === operation.features.length
  ) {
    return { kind: 'feature_analysis', target: operation.target, features: operation.features };
  }
  if (
    kind === 'time_aggregation' &&
    typeof operation.timeColumn === 'string' &&
    typeof operation.valueColumn === 'string' &&
    operation.timeColumn !== operation.valueColumn &&
    ['day', 'week', 'month'].includes(operation.interval) &&
    ['sum', 'average'].includes(operation.aggregate)
  ) {
    return {
      kind: 'time_aggregation',
      timeColumn: operation.timeColumn,
      valueColumn: operation.valueColumn,
      interval: operation.interval,
      aggregate: operation.aggregate,
    };
  }
  throw new UploadError(400, 'Choose a supported operation and fill in its options.');
}

export function select_group_columns(operation) {
  if (typeof operation.groupBy !== 'string' || typeof operation.sumColumn !== 'string') {
    throw new UploadError(400, 'Choose a group column and a column to sum.');
  }
  return { groupBy: operation.groupBy, sumColumn: operation.sumColumn };
}
