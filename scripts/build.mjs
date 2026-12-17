// Bundles the importer with esbuild into dist/import-csv/index.mjs and zips it to
// dist/import-csv.zip, the path the CloudFormation template's Code property points at.
// `aws cloudformation package` uploads the zip to S3 and rewrites the template.
import { build } from 'esbuild';
import { createWriteStream, mkdirSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ZipArchive } from 'archiver';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const dist = join(root, 'dist');
const HANDLERS = ['import-csv'];

rmSync(dist, { recursive: true, force: true });

function zip(dir, file) {
  return new Promise((resolve, reject) => {
    const output = createWriteStream(file);
    const archive = new ZipArchive({ zlib: { level: 9 } });
    output.on('close', resolve);
    archive.on('error', reject);
    archive.pipe(output);
    // A fixed date keeps the zip byte-identical between builds of the same code.
    archive.directory(dir, false, (entry) => ({ ...entry, date: new Date('2026-01-01T00:00:00Z') }));
    archive.finalize();
  });
}

for (const name of HANDLERS) {
  const outdir = join(dist, name);
  mkdirSync(outdir, { recursive: true });
  await build({
    entryPoints: [join(root, 'src/handlers', `${name}.ts`)],
    outfile: join(outdir, 'index.mjs'),
    bundle: true,
    platform: 'node',
    target: 'node22',
    format: 'esm',
    // Bundle the AWS SDK too, so the deployed code runs the exact versions that were tested.
    banner: { js: "import { createRequire } from 'module'; const require = createRequire(import.meta.url);" },
    minify: true,
    keepNames: true,
    sourcemap: true,
    legalComments: 'none',
    logLevel: 'warning',
  });
  await zip(outdir, join(dist, `${name}.zip`));
  console.log(`built dist/${name}.zip`);
}
