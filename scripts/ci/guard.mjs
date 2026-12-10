// Zero-dependency CI guard for quant-flow: license firewall, banned paths, ADR-031 boundary.
// Exit code 1 on any violation. Codes use the LIC-* / BND-* prefixes.
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative, sep } from 'node:path';

const root = process.argv[2] ?? process.cwd();
const SKIP = new Set(['.git', 'node_modules']);
const BANNED_DIRS = new Set(['ee', 'enterprise', 'proprietary']);
const BANNED_LICENSES = /\b(AGPL|LGPL|GPL|SSPL|BUSL|BSL-1\.1|Commons[- ]Clause|Elastic-2\.0)\b/i;
const ALLOWED_LICENSES = new Set(['MIT', 'Apache-2.0', 'BSD-2-Clause', 'BSD-3-Clause', 'ISC', '0BSD']);
const PLATFORM_IMPORT = /(?:from\s+|import\s*\(\s*|require\s*\(\s*)['"](?:[^'"]*[\\/])?quant-platform[\\/][^'"]*['"]/;

const violations = [];
const files = [];

(function walk(dir) {
  for (const name of readdirSync(dir)) {
    if (SKIP.has(name)) continue;
    const full = join(dir, name);
    const rel = relative(root, full).split(sep).join('/');
    if (statSync(full).isDirectory()) {
      if (BANNED_DIRS.has(name.toLowerCase())) violations.push(`LIC-EE-PATH ${rel}/`);
      walk(full);
    } else {
      files.push({ full, rel, name });
    }
  }
})(root);

for (const f of files) {
  if (f.name === 'package.json') {
    const pkg = JSON.parse(readFileSync(f.full, 'utf8'));
    if (pkg.license && !ALLOWED_LICENSES.has(pkg.license)) violations.push(`LIC-PKG-LICENSE ${f.rel}: ${pkg.license}`);
    for (const field of ['dependencies', 'optionalDependencies', 'peerDependencies']) {
      for (const dep of Object.keys(pkg[field] ?? {})) {
        if (dep.startsWith('@temporalio/') && /cloud/i.test(dep)) violations.push(`LIC-CLOUD-SDK ${f.rel}: ${dep}`);
        if (/enterprise|(^|\/)ee($|-)/i.test(dep)) violations.push(`LIC-EE-DEP ${f.rel}: ${dep}`);
      }
    }
  }
  if (/\.(m?js|cjs|ts|tsx|jsx)$/.test(f.name)) {
    const src = readFileSync(f.full, 'utf8');
    if (PLATFORM_IMPORT.test(src)) violations.push(`BND-PLATFORM-IMPORT ${f.rel}`);
    const header = src.split('\n').slice(0, 15).join('\n');
    if (/SPDX-License-Identifier:/.test(header) && BANNED_LICENSES.test(header)) violations.push(`LIC-SPDX ${f.rel}`);
  }
}

const license = readFileSync(join(root, 'LICENSE'), 'utf8');
if (!/^MIT License/m.test(license)) violations.push('LIC-ROOT LICENSE is not MIT');
const manifest = JSON.parse(readFileSync(join(root, 'REPO_MANIFEST.json'), 'utf8'));
if (manifest.name !== 'quant-flow') violations.push('BND-MANIFEST name mismatch');
for (const u of manifest.upstreams ?? []) {
  if (!ALLOWED_LICENSES.has(u.license)) violations.push(`LIC-UPSTREAM ${u.repo}: ${u.license}`);
}

if (violations.length) {
  console.error(`guard: ${violations.length} violation(s)`);
  for (const v of violations) console.error(`  ${v}`);
  process.exit(1);
}
console.log(`guard: OK (${files.length} files scanned)`);
