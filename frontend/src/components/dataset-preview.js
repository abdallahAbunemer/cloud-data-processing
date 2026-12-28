import { useState } from 'react';
import { formatPreviewRows } from '@backend/processing/records.js';
import DatasetOperations from './dataset-operations';
import RowPagination from './row-pagination';

const format_number = new Intl.NumberFormat('en-US', { maximumSignificantDigits: 8 });
const format_count = new Intl.NumberFormat('en-US');

function download_profile(profile, filename, prepared) {
  const json = JSON.stringify(profile, null, 2) + '\n';
  const blob = new Blob([json], { type: 'application/json' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  const name = filename.replace(/\.(csv|json|parquet)$/i, '');
  link.href = url;
  link.download = name + (prepared ? '-prepared-profile.json' : '-profile.json');
  document.body.append(link);
  link.click();
  link.remove();
  // Release the URL after the download starts.
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function NumericMetricCell({ value }) {
  if (value == null) {
    return <td>–</td>;
  }
  return <td title={String(value)}>{format_number.format(value)}</td>;
}

function Profile({ profile, filename, prepared }) {
  const {
    rowCount: row_count,
    columnCount: column_count,
    missingValueCount: missing_value_count,
    columns,
  } = profile;

  return (
    <section className="surface profile" aria-labelledby="profile-heading">
      <div className="profile-heading">
        <div>
          <h2 id="profile-heading">Data profile</h2>
          <p className="dataset-name">
            {filename}
            {prepared && ' · Prepared data'}
          </p>
        </div>
        <button
          className="quiet-button"
          type="button"
          onClick={() => download_profile(profile, filename, prepared)}
        >
          Download JSON
        </button>
      </div>
      <dl className="import-summary" aria-label="Dataset summary">
        <div>
          <dt>Rows</dt>
          <dd>{format_count.format(row_count)}</dd>
        </div>
        <div>
          <dt>Columns</dt>
          <dd>{format_count.format(column_count)}</dd>
        </div>
        <div>
          <dt>Missing values</dt>
          <dd>{format_count.format(missing_value_count)}</dd>
        </div>
        {profile.sizeBytes != null && (
          <div>
            <dt>Upload size</dt>
            <dd>{format_number.format(profile.sizeBytes / 1048576)} MiB</dd>
          </div>
        )}
      </dl>
      {columns.length === 0 ? (
        <p className="no-columns">There are no columns to summarize.</p>
      ) : (
        <div className="table-scroll" role="region" aria-label="Column statistics" tabIndex={0}>
          <table aria-labelledby="profile-heading">
            <thead>
              <tr>
                {['Column', 'Type', 'Missing', 'Min', 'Max', 'Mean'].map((label) => (
                  <th scope="col" key={label}>
                    {label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {columns.map((column) => (
                <tr key={column.name}>
                  <th scope="row" title={column.name}>
                    {column.name || '(unnamed)'}
                  </th>
                  <td>
                    <span className="column-type">{column.sparkType || column.type}</span>
                  </td>
                  <td>{format_count.format(column.missing)}</td>
                  <NumericMetricCell value={column.min} />
                  <NumericMetricCell value={column.max} />
                  <NumericMetricCell value={column.mean} />
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function ImportedRows({ profile, prepared }) {
  const [start, setStart] = useState(0);
  const title = prepared ? 'Prepared rows' : 'Imported rows';
  const rows = profile.preview || [];
  const names = profile.columns.slice(0, 12).map((c) => c.name);
  const page = formatPreviewRows('json', rows.slice(start, start + 10), names);
  return (
    <section className="surface imported-rows" aria-labelledby="imported-rows-heading">
      <div className="preview-table-heading">
        <h2 id="imported-rows-heading">{title}</h2>
        <p>
          Spark preview: {format_count.format(rows.length)} of {format_count.format(profile.rowCount)}{' '}
          rows{profile.columns.length > 12 ? ' · First 12 columns' : ''}
        </p>
      </div>
      {rows.length ? (
        <>
          <div className="table-scroll" role="region" aria-label={title} tabIndex={0}>
            <table>
              <thead>
                <tr>
                  {names.map((name) => (
                    <th key={name} scope="col">
                      {name}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {page.map((row, i) => (
                  <tr key={start + i}>
                    {row.map((value, j) => (
                      <td key={j}>{value == null ? 'Missing' : String(value)}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <RowPagination
            start={start}
            total={rows.length}
            onPage={setStart}
            label={title + ' pagination'}
          />
        </>
      ) : (
        <p className="no-columns">No rows available.</p>
      )}
    </section>
  );
}

export default function DatasetPreview({ dataset, onDatasetId }) {
  const [prepared, set_prepared] = useState(dataset.initialPrepared ?? null);
  const active = prepared ?? dataset;

  function update_prepared(next) {
    set_prepared(next);
    onDatasetId(next?.datasetId ?? dataset.datasetId);
  }

  return (
    <div className="dataset-preview">
      <Profile profile={active.profile} filename={active.filename} prepared={!!prepared} />
      {active.profile.cluster && (
        <p className="spark-status">
          Spark cluster: {active.profile.cluster.workerCount} registered workers ·{' '}
          {active.profile.cluster.cores} cores
        </p>
      )}
      <ImportedRows key={active.datasetId} profile={active.profile} prepared={!!prepared} />
      <DatasetOperations dataset={active} original={dataset} onPrepared={update_prepared} />
    </div>
  );
}
