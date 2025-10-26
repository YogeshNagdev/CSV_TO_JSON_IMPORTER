const fs = require('fs');
const readline = require('readline');
const express = require('express');
const { Pool } = require('pg');
require('dotenv').config();

const CSV_FILE_PATH = process.env.CSV_FILE_PATH || './data/users.sample.csv';
const BATCH_SIZE = parseInt(process.env.BATCH_SIZE || '500', 10);

const pool = new Pool({
  host: process.env.PGHOST || "localhost",
  port: parseInt(process.env.PGPORT || "5432", 10),
  user: process.env.PGUSER || "postgres",
  password: process.env.PGPASSWORD || "postgres",
  database: process.env.PGDATABASE || "testdb",
});

(async () => {
  try {
    const client = await pool.connect();
    console.log("✅ Connected to PostgreSQL successfully!");
    client.release();
  } catch (err) {
    console.error("❌ Database connection failed:", err.message);
  }
})();

// Utility: set nested value by dotted path
function setDeep(obj, path, value) {
  if (!path) return;
  const parts = path.split('.');
  let cur = obj;
  for (let i = 0; i < parts.length; i++) {
    const p = parts[i];
    if (i === parts.length - 1) {
      cur[p] = value;
    } else {
      if (cur[p] == null || typeof cur[p] !== 'object') cur[p] = {};
      cur = cur[p];
    }
  }
}

function getDeep(obj, path) {
  if (!path) return undefined;
  const parts = path.split('.');
  let cur = obj;
  for (const p of parts) {
    if (cur == null) return undefined;
    cur = cur[p];
  }
  return cur;
}


function parseCSVLineToFields(line) {
  const fields = [];
  let cur = '';
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (ch === '"') {
     
      if (inQuotes && line[i + 1] === '"') {
        cur += '"';
        i++;
      } else {
        inQuotes = !inQuotes;
      }
    } else if (ch === ',' && !inQuotes) {
      fields.push(cur);
      cur = '';
    } else {
      cur += ch;
    }
  }
  fields.push(cur);
  return fields;
}


function buildObjectFromHeaders(headers, values) {
  const obj = {};
  for (let i = 0; i < headers.length; i++) {
    const header = (headers[i] || '').trim();
    const raw = values[i] != null ? values[i].trim() : '';
    const val = raw === '' ? null : raw;
    if (header) setDeep(obj, header, val);
  }
  return obj;
}

// Transform nested object into DB row schema
function transformForDB(record) {
  const first = getDeep(record, 'name.firstName') || getDeep(record, 'name.first') || '';
  const last = getDeep(record, 'name.lastName') || getDeep(record, 'name.last') || '';
  const fullName = [first, last].filter(Boolean).join(' ') || null;

  const ageRaw = getDeep(record, 'age');
  const age = ageRaw != null ? parseInt(ageRaw, 10) : null;

  const address = getDeep(record, 'address') || null;

  const additional = {};
  for (const key of Object.keys(record)) {
    if (key === 'name' || key === 'age' || key === 'address') continue;
    additional[key] = record[key];
  }

  return {
    name: fullName,
    age: age,
    address: address,
    additional_info: Object.keys(additional).length ? additional : null,
  };
}

// Insert batch into Postgres
async function insertBatch(client, rows) {
  if (!rows.length) return;
  const values = [];
  const placeholders = rows.map((r, i) => {
    const idx = i * 4;
    values.push(r.name, r.age, r.address ? JSON.stringify(r.address) : null, r.additional_info ? JSON.stringify(r.additional_info) : null);
    return `($${idx + 1}, $${idx + 2}, $${idx + 3}::jsonb, $${idx + 4}::jsonb)`;
  }).join(',');

  const sql = `INSERT INTO public.users (name, age, address, additional_info) VALUES ${placeholders}`;
  await client.query(sql, values);
}

// Age distribution helpers
function accumulateAgeDistribution(dist, age) {
  if (age == null || Number.isNaN(age)) return;
  if (age < 20) dist['<20']++;
  else if (age <= 40) dist['20-40']++;
  else if (age <= 60) dist['40-60']++;
  else dist['>60']++;
}

function printAgeDistribution(dist, total) {
  console.log('\nAge distribution report:');
  const buckets = [
    ['<20', '< 20'],
    ['20-40', '20 to 40'],
    ['40-60', '40 to 60'],
    ['>60', '> 60']
  ];
  for (const [key, label] of buckets) {
    const count = dist[key] || 0;
    const pct = total ? Math.round((count / total) * 100) : 0;
    console.log(`${label.padEnd(12)} ${pct}% (${count}/${total})`);
  }
}

// Process CSV streaming and insert in batches
async function processCSVFile(filePath, options = {}) {
  if (!fs.existsSync(filePath)) throw new Error(`CSV file not found: ${filePath}`);

  const rl = readline.createInterface({
    input: fs.createReadStream(filePath),
    crlfDelay: Infinity,
  });

  console.log("🔍 Reading file:", filePath);

  let headers = null;
  let batch = [];
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    let total = 0;
    const ageDist = { '<20': 0, '20-40': 0, '40-60': 0, '>60': 0 };

    for await (const lineRaw of rl) {
      const line = lineRaw.replace(/\r$/, ''); // strip CR if present
      if (!headers) {
        headers = parseCSVLineToFields(line).map(h => h.trim());
        continue;
      }
      if (line.trim() === '') continue; // skip empty lines
      const fields = parseCSVLineToFields(line);
      const nested = buildObjectFromHeaders(headers, fields);
      const dbRow = transformForDB(nested);
      accumulateAgeDistribution(ageDist, dbRow.age);
      // Validate essential fields: name & age
      if (dbRow.name == null || dbRow.age == null || Number.isNaN(dbRow.age)) {
        // Skip or optionally handle invalid record — here we skip and continue
        console.warn('Skipping row with missing/invalid name or age:', dbRow);
        continue;
      }
      batch.push(dbRow);
      total++;

      if (batch.length >= BATCH_SIZE) {
        console.log(`📦 Inserting batch of ${batch.length} records...`);
        await insertBatch(client, batch);
        batch = [];
      }
    }

    if (batch.length) await insertBatch(client, batch);
    console.log("✅ Final batch inserted!");
    await client.query('COMMIT');
    printAgeDistribution(ageDist, total);
    console.log(`Imported ${total} records`);
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Error during import:', err.message || err);
    throw err;
  } finally {
    client.release();
  }
}

// Express API
const app = express();
app.use(express.json());

app.post('/import', async (req, res) => {
  const file = req.body.filePath || CSV_FILE_PATH;
  try {
    await processCSVFile(file);
    res.json({ ok: true, message: 'Import completed' });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/health', (req, res) => res.json({ ok: true }));

const PORT = parseInt(process.env.PORT || process.env.port || '3000', 10);
app.listen(PORT, async () => {
  console.log(`Server listening on ${PORT}`);
  if (process.env.RUN_ON_START === 'true') {
    console.log('RUN_ON_START is true — starting an import');
    try {
      await processCSVFile(CSV_FILE_PATH);
    } catch (err) {
      console.error('Startup import failed:', err.message || err);
    }
  }
});

// Exported for tests
module.exports = { processCSVFile };
