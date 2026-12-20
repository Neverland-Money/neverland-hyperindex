#!/usr/bin/env tsx
/**
 * Export the leaderboard state a full recomputation leaves behind at the prefill boundary.
 *
 * `export-tides.ts` writes the two entities a Tide is *scored* into -- LeaderboardEpoch and
 * UserEpochStats. Settlement writes ten more, and prefill suppresses settlement across the
 * prefilled span, so without this snapshot those ten are never rebuilt: a prefilled database
 * ends up missing lifetime totals, per-epoch bucket indices, daily activity and per-epoch
 * totals that a full sync would have. Measured against a full sync before this existed:
 * UserIndex -82%, UserPoints -64%, UserDailyActivity -47%, LeaderboardTotals absent for
 * Tides 2-8.
 *
 * The snapshot is taken AT THE BOUNDARY, not at head. Cumulative entities (UserPoints,
 * UserLeaderboardState, ...) have no epoch column to slice on, so a snapshot taken later
 * would carry live-Tide accrual into the prefilled state. Sync the source database with
 * `end_block` set to the last block of the prefilled span, so the database IS the handoff.
 *
 * Precision rules match export-tides.ts: every column is read as text through
 * `COPY ... FORMAT csv`, and `numeric` columns are written as QUOTED strings. A bare JSON
 * number loses its low digits above 2^53 the moment anything calls JSON.parse.
 *
 *   pnpm run export:snapshot -- --boundary-block 125039690 --docker neverland-postgres
 *
 * If a lending change would rescore settled Tides, pass the old scoring replay in --docker
 * and the corrected replay in --lending-docker. Both must stop at the same handoff block.
 *
 * The handoff block must be the last block before the next Tide starts. The loader restores
 * the image at that Tide's first event, which would undo any later change in the settlement
 * gap, so the export checks the boundary against block timestamps from Monad RPC.
 */
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';

import { monadChain } from '../src/helpers/viem';
import { optionValue, parseCsv } from './export-tides';

/**
 * Entities settlement writes that `export-tides.ts` does not cover. Every one of these is
 * produced by a code path prefill suppresses, so each must be restored from disk or a prefilled
 * database silently diverges from a full sync.
 */
export const SNAPSHOT_TABLES = [
  'UserIndex',
  'LeaderboardTotals',
  'ScoreBucket',
  'UserEpochFinalization',
  'UserDailyActivity',
  'UserPoints',
  'UserReservePoints',
  'UserLeaderboardState',
  'UserMultiplierSnapshot',
  'UserSpecialEditionAggregate',
  // Chain-derived entities that settlement ALSO writes. They are rebuilt from events during the
  // span, but settlement's contribution to them is suppressed, so they end the span in a
  // different state than a full recomputation. Verified by A/B diff: each of these was the only
  // remaining class of drift once the leaderboard entities above were restored.
  'User',
  'UserReserveList',
  'UserLPPosition',
  'UserLPEpochCursor',
  'UserLPStats',
  'LPPoolFeeStats',
  'PriceOracleAsset',
] as const;

export type ColumnType = 'bigint' | 'int' | 'float' | 'text' | 'bool' | 'textArray' | 'bigintArray';

export interface Column {
  readonly name: string;
  readonly type: ColumnType;
}

/**
 * Postgres type -> encoding. Envio maps BigInt! to `numeric`, Int! to `integer`, Float to
 * `double precision`, String to `text`, Boolean to `boolean`. Typing the columns from the
 * catalog rather than from a hardcoded field-name list is what lets this scale past the two
 * tables export-tides.ts special-cases.
 */
export function classify(dataType: string, elementType: string | null): ColumnType {
  if (dataType === 'ARRAY') {
    if (elementType === 'numeric') return 'bigintArray';
    if (elementType && elementType !== 'text') {
      throw new Error(`unsupported array element type: ${elementType}`);
    }
    return 'textArray';
  }
  if (dataType === 'numeric') return 'bigint';
  if (dataType === 'integer' || dataType === 'bigint' || dataType === 'smallint') return 'int';
  if (dataType === 'double precision' || dataType === 'real') return 'float';
  if (dataType === 'boolean') return 'bool';
  return 'text';
}

/** `\N` marks SQL NULL so an empty text value stays distinguishable from a missing one. */
export function buildSnapshotCopySql(table: string, columns: readonly Column[]): string {
  const selected = columns.map(c => `"${c.name}"::text`).join(',');
  return `copy (select ${selected} from "${table}" order by "id") to stdout with (format csv, null '\\N')`;
}

/** Postgres array text (`{a,b,"c,d"}`) -> string[]. */
export function parsePgArray(text: string): string[] {
  if (text === '{}') return [];
  const inner = text.slice(1, -1);
  const out: string[] = [];
  let field = '';
  let quoted = false;
  for (let i = 0; i < inner.length; i++) {
    const ch = inner[i];
    if (quoted) {
      if (ch === '\\') {
        field += inner[++i] ?? '';
      } else if (ch === '"') {
        quoted = false;
      } else field += ch;
      continue;
    }
    if (ch === '"') quoted = true;
    else if (ch === ',') {
      out.push(field);
      field = '';
    } else field += ch;
  }
  out.push(field);
  return out;
}

/**
 * One cell, as the JSON text it should appear as. BigInts are quoted; ints and floats stay bare
 * numbers (Postgres emits shortest round-trip text for doubles under extra_float_digits=1);
 * NULL becomes `null`.
 */
export function encodeCell(value: string | null, type: ColumnType): string {
  if (value === null) return 'null';
  switch (type) {
    case 'bigint':
      return JSON.stringify(value);
    case 'int':
    case 'float':
      return value;
    case 'bool':
      return value === 't' || value === 'true' ? 'true' : 'false';
    case 'bigintArray':
    case 'textArray':
      return JSON.stringify(parsePgArray(value));
    default:
      return JSON.stringify(value);
  }
}

export interface TableDump {
  readonly columns: readonly Column[];
  readonly rows: readonly (string | null)[][];
}

/**
 * Rows are arrays, not objects: at ~100k rows for UserDailyActivity and UserMultiplierSnapshot,
 * repeating the key names per row would multiply the file size for no gain. `columns` carries
 * the order and the types.
 */
export function encodeSnapshot(
  tables: Readonly<Record<string, TableDump>>,
  boundaryBlock: number,
  lastTide: number,
  exportedAt: string,
  separateLendingReplay = false
): string {
  const parts: string[] = [];
  parts.push('{');
  parts.push(`  "boundaryBlock": ${boundaryBlock},`);
  // prefill refuses to apply the image unless this matches the last tide file present, so an
  // end-of-Tide-N snapshot can never be stamped after a different tide has been removed or added.
  parts.push(`  "lastTide": ${lastTide},`);
  parts.push(`  "exportedAt": ${JSON.stringify(exportedAt)},`);
  const source = separateLendingReplay
    ? 'Full scoring and corrected lending replays with PREFILL_HISTORIC_EPOCHS=false at the same end_block'
    : 'full resync with PREFILL_HISTORIC_EPOCHS=false, stopped at end_block';
  parts.push(`  "source": ${JSON.stringify(source)},`);
  parts.push('  "tables": {');
  const names = Object.keys(tables);
  names.forEach((name, ti) => {
    const dump = tables[name];
    parts.push(`    ${JSON.stringify(name)}: {`);
    parts.push(
      `      "columns": [${dump.columns.map(c => `{"name":${JSON.stringify(c.name)},"type":${JSON.stringify(c.type)}}`).join(',')}],`
    );
    parts.push(`      "rowCount": ${dump.rows.length},`);
    if (dump.rows.length === 0) {
      parts.push('      "rows": []');
    } else {
      parts.push('      "rows": [');
      dump.rows.forEach((row, ri) => {
        const cells = dump.columns.map((c, ci) => encodeCell(row[ci] ?? null, c.type));
        parts.push(`        [${cells.join(',')}]${ri === dump.rows.length - 1 ? '' : ','}`);
      });
      parts.push('      ]');
    }
    parts.push(`    }${ti === names.length - 1 ? '' : ','}`);
  });
  parts.push('  }');
  parts.push('}');
  return parts.join('\n') + '\n';
}

function psql(sql: string, container?: string): string {
  const args = container
    ? ['exec', '-i', container, 'psql', '-U', 'postgres', '-d', 'envio', '-tAc', sql]
    : ['-U', 'postgres', '-d', 'envio', '-tAc', sql];
  return execFileSync(container ? 'docker' : 'psql', args, {
    encoding: 'utf8',
    maxBuffer: 1024 * 1024 * 512,
  });
}

function describeTable(table: string, container?: string): Column[] {
  const sql = `select c.column_name || '|' || c.data_type || '|' || coalesce(e.data_type,'')
    from information_schema.columns c
    left join information_schema.element_types e
      on e.object_catalog = c.table_catalog and e.object_schema = c.table_schema
     and e.object_name = c.table_name and e.object_type = 'TABLE'
     and e.collection_type_identifier = c.dtd_identifier
    where c.table_schema = 'public' and c.table_name = '${table}'
    order by c.ordinal_position`;
  const lines = psql(sql, container)
    .split('\n')
    .map(l => l.trim())
    .filter(Boolean);
  if (!lines.length) throw new Error(`table ${table} not found`);
  return lines.map(line => {
    const [name, dataType, elementType] = line.split('|');
    return { name, type: classify(dataType, elementType || null) };
  });
}

function readTable(table: string, container?: string): TableDump {
  const columns = describeTable(table, container);
  const csv = psql(buildSnapshotCopySql(table, columns), container);
  const rows = parseCsv(csv).map(cells =>
    columns.map((_, i) => {
      const cell = cells[i];
      return cell === undefined || cell === '\\N' ? null : cell;
    })
  );
  return { columns, rows };
}

/**
 * The new replay owns the positions and their checkpoints. Retain the old replay's points
 * and links by primary key, even if a fee mint introduced a new position between two rows.
 * A new position has no settled points. Never discard an existing scored position.
 */
export function keepSettledFields(
  corrected: TableDump,
  settled: TableDump,
  fields: readonly string[],
  empty: string | null,
  closedPositions?: ReadonlySet<string>
): TableDump {
  const index = (dump: TableDump, field: string) => {
    const i = dump.columns.findIndex(c => c.name === field);
    if (i < 0) throw new Error(`missing snapshot column ${field}`);
    return i;
  };
  const id = index(corrected, 'id');
  const oldId = index(settled, 'id');
  const mapping = fields.map(field => [index(corrected, field), index(settled, field)]);
  const old = new Map(settled.rows.map(row => [row[oldId], row]));
  const rows = corrected.rows.map(row => {
    const previous = old.get(row[id]);
    old.delete(row[id]);
    const result = [...row];
    for (const [to, from] of mapping) result[to] = previous ? previous[from] : empty;
    return result;
  });
  for (const [key, row] of old) {
    // Positions closed before scoring began can have a historic checkpoint only
    // because of rounding dust. Keep its earned points and timestamps. Absence of
    // a new checkpoint alone is insufficient evidence that a position closed.
    if (closedPositions) {
      if (!key || !closedPositions.has(key)) {
        throw new Error(`corrected replay is missing a checkpoint for ${key}`);
      }
      const balances = ['lastDepositTokens', 'lastDepositUsd', 'lastBorrowTokens', 'lastBorrowUsd'];
      rows.push(
        corrected.columns.map(({ name }) => {
          if (name === 'lastEligibleDepositRaw') return null;
          return balances.includes(name) ? '0' : row[index(settled, name)];
        })
      );
      continue;
    }
    if (mapping.some(([, from]) => row[from] !== empty)) {
      throw new Error(`corrected replay is missing scored row ${key}`);
    }
  }
  return { columns: corrected.columns, rows };
}

/**
 * The loader restores the image at the next Tide's first event, so every row the settlement
 * gap changed after the boundary would revert to its boundary value. Only the last block
 * before that Tide opens covers the whole gap.
 */
export function assertBoundaryCoversGap(
  boundaryBlock: number,
  boundaryTimestamp: number,
  nextBlockTimestamp: number,
  nextTideStart: number
): void {
  if (boundaryTimestamp < nextTideStart && nextBlockTimestamp >= nextTideStart) return;
  throw new Error(
    `block ${boundaryBlock} (timestamp ${boundaryTimestamp}, next block ${nextBlockTimestamp}) ` +
      `is not the last block before the next Tide opens at ${nextTideStart}`
  );
}

function checkBoundary(boundaryBlock: number, container?: string): number {
  // `--boundary-block` is only a label written into the file; the DATA comes from whatever the
  // database currently holds. Exporting from a database that has run past the boundary produces
  // a file that CLAIMS to be a boundary image while carrying live-Tide rows -- the cumulative
  // tables have no epoch column, so nothing downstream can detect it. Refuse outright unless the
  // indexer stopped exactly where the caller says it did.
  const [progress, endBlock] = psql(
    `select "progressBlock", "endBlock" from "_meta" where "chainId" = 143`,
    container
  ).trim().split('|');
  if (progress === '') {
    throw new Error('cannot read _meta.progressBlock; is this an indexed database?');
  }
  if (Number(progress) !== boundaryBlock || Number(endBlock) !== boundaryBlock) {
    throw new Error(
      `database is at block ${progress} with end_block ${endBlock}, expected ${boundaryBlock}. ` +
        'Sync with PREFILL_HISTORIC_EPOCHS=false and end_block set to the boundary, then export.'
    );
  }

  // A scheduled future Tide is also inactive. Require a closed current Tide in the
  // settlement gap so a running Tide can never be included in the cumulative state.
  const lastTideRaw = psql(
    `select e."epochNumber" from "LeaderboardState" s
     join "LeaderboardEpoch" e on e."epochNumber" = s."currentEpochNumber"
     where s.id = 'current' and not s."isActive" and not e."isActive"
       and e."endTime" > 0 and e."endBlock" > 0`,
    container
  ).trim();
  const lastTide = Number(lastTideRaw);
  if (!Number.isInteger(lastTide) || lastTide < 1) {
    throw new Error('the database must be in the settlement gap after a closed Tide');
  }
  return lastTide;
}

// Check the lending replay once at export. The loader can then restore each row without
// querying the database for every user or trying to repair negative balances on the fly.
function checkLendingState(container?: string): void {
  const invalid = psql(
    `with debts as (
       select "user_id", count(*) as n from "UserReserve"
       where "scaledDebt" > 0 group by "user_id"
     )
     select exists (
       select 1 from "User" u full join debts d on u.id = d."user_id"
       where u."borrowedReservesCount" is distinct from coalesce(d.n, 0)
     ) or exists (
       select 1 from "UserReservePoints"
       where least("lastDepositTokens", "lastDepositUsd", "lastBorrowTokens", "lastBorrowUsd") < 0
     )`,
    container
  ).trim();
  if (invalid !== 'f') {
    throw new Error('inconsistent open debt counts or negative lending checkpoints');
  }
}

function nextTideStart(lastTide: number, container?: string): number {
  const start = Number(
    psql(
      `select coalesce(nullif("startTime", 0), "scheduledStartTime")
       from "LeaderboardEpoch" where "epochNumber" = ${lastTide + 1}`,
      container
    ).trim()
  );
  if (!Number.isSafeInteger(start) || start <= 0) {
    throw new Error(`cannot read the start of Tide ${lastTide + 1}`);
  }
  return start;
}

async function blockTimestamp(blockNumber: number): Promise<number> {
  const url = process.env.RPC_URL_143 ?? monadChain.rpcUrls.default.http[0];
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'eth_getBlockByNumber',
      params: [`0x${blockNumber.toString(16)}`, false],
    }),
  });
  const body = (await response.json()) as { result?: { timestamp?: string } | null };
  const timestamp = Number(body.result?.timestamp);
  if (!response.ok || !Number.isSafeInteger(timestamp)) {
    throw new Error(`cannot read the timestamp of block ${blockNumber}`);
  }
  return timestamp;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const at = (flag: string) => optionValue(argv, flag);
  const boundaryRaw = at('--boundary-block');
  if (!boundaryRaw) throw new Error('--boundary-block is required');
  const boundaryBlock = Number(boundaryRaw);
  if (!Number.isInteger(boundaryBlock)) throw new Error('--boundary-block must be an integer');
  const container = at('--docker');
  const dir = at('--out') ?? path.resolve(process.cwd(), 'data');
  const stamp = new Date().toISOString().replace(/\.\d{3}Z$/, 'Z');

  const lastTide = checkBoundary(boundaryBlock, container);
  const lending = at('--lending-docker');
  if (lending && checkBoundary(boundaryBlock, lending) !== lastTide) {
    throw new Error('scoring and lending replays ended on different Tides');
  }
  checkLendingState(lending ?? container);

  const nextStart = nextTideStart(lastTide, container);
  const [boundaryTime, nextBlockTime] = await Promise.all([
    blockTimestamp(boundaryBlock),
    blockTimestamp(boundaryBlock + 1),
  ]);
  assertBoundaryCoversGap(boundaryBlock, boundaryTime, nextBlockTime, nextStart);

  const tables: Record<string, TableDump> = {};
  for (const table of SNAPSHOT_TABLES) {
    let dump: TableDump;
    if (lending && table === 'User') {
      dump = keepSettledFields(
        readTable(table, lending),
        readTable(table, container),
        ['points_id'],
        null
      );
    } else if (lending && table === 'UserReservePoints') {
      const closed = psql(
        `select "user_id" || ':' || "reserve_id" from "UserReserve"
         where "scaledATokenBalance" = 0 and "currentATokenBalance" = 0
           and "scaledDebt" = 0 and "currentDebt" = 0`,
        lending
      );
      dump = keepSettledFields(
        readTable(table, lending),
        readTable(table, container),
        ['depositPoints', 'borrowPoints', 'totalPoints'],
        '0',
        new Set(closed.trim().split('\n'))
      );
    } else {
      // The oracle price integrals and the reserve lists go with the lending checkpoints.
      const useLending = lending && (table === 'UserReserveList' || table === 'PriceOracleAsset');
      dump = readTable(table, useLending ? lending : container);
    }
    tables[table] = dump;
    console.log(`${table}: ${dump.rows.length} rows, ${dump.columns.length} columns`);
  }

  // Gzipped: these artifacts ship through git (the deploy bind-mounts the repo), history is
  // append-only, and a tide closes monthly. Raw that is ~1.4 GB/year of unreclaimable history;
  // compressed it is ~200 MB/year. prefill reads .gz in preference to the plain file.
  const file = path.join(dir, 'prefill-snapshot.json.gz');
  const json = encodeSnapshot(tables, boundaryBlock, lastTide, stamp, Boolean(lending));
  fs.writeFileSync(file, zlib.gzipSync(Buffer.from(json, 'utf8'), { level: 9 }));
  const bytes = fs.statSync(file).size;
  console.log(
    `wrote ${file} (${(bytes / 1024 / 1024).toFixed(1)} MB gz, ` +
      `${(Buffer.byteLength(json) / 1024 / 1024).toFixed(1)} MB raw, boundary block ${boundaryBlock}, last tide ${lastTide})`
  );
  // A stale uncompressed copy would still be read when the .gz is removed, so drop it.
  const plain = path.join(dir, 'prefill-snapshot.json');
  if (fs.existsSync(plain)) {
    fs.rmSync(plain);
    console.log(`removed stale ${plain}`);
  }
}

if (process.argv[1] && process.argv[1].endsWith('export-snapshot.ts')) {
  main().catch(error => {
    console.error(error);
    process.exitCode = 1;
  });
}
