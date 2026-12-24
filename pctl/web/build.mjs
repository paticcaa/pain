import { execFileSync } from 'node:child_process';
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, join, relative } from 'node:path';

// Reuse the locked dependencies across debug and release builds.
const out = process.env.OUT_DIR;
const stamp = 'node_modules/.rinne-lock';
const lock = Buffer.concat([readFileSync('package.json'), readFileSync('package-lock.json')]);
if (!existsSync(stamp) || !readFileSync(stamp).equals(lock)) {
  execFileSync('npm', ['ci', '--include=dev', '--include=optional', '--ignore-scripts',
    '--prefer-offline', '--no-audit', '--no-fund'], {stdio: 'inherit'});
  writeFileSync(stamp, lock);
}

const { build } = await import('esbuild');
const { compile } = await import('svelte/compiler');
const { parse } = await import('acorn');
const styles = new Map();
const { metafile } = await build({
  entryPoints: ['snow/index.js'],
  outfile: join(out, 'snow.js'),
  format: 'esm',
  bundle: true,
  minify: true,
  metafile: true,
  legalComments: 'eof',
  loader: {'.svg': 'text'},
  plugins: [{
    name: 'svelte',
    setup(builder) {
      builder.onLoad({filter: /\.svelte$/}, ({path}) => {
        const {js} = compile(readFileSync(path, 'utf8'), {filename: path, css: 'external'});
        return {contents: js.code};
      });
      // The precompiled components inject a <style> at runtime. Keep Rinne's
      // self-only CSP and ship those exact rules in the external stylesheet.
      builder.onLoad({filter: /@snowui-design-system\/components\/.*\.js$/}, ({path}) => {
        const rules = [];
        const code = readFileSync(path, 'utf8').replace(/ style="([^"`$]+)"/g, (_, declarations) => {
          const key = basename(path, '.js') + rules.length;
          rules.push(`[data-snow-style="${key}"] { ${declarations} }`);
          return ` data-snow-style="${key}"`;
        });
        const inject = '$.append_styles($$anchor, $$css);';
        if (code.includes(inject)) {
          const {body} = parse(code, {sourceType: 'module', ecmaVersion: 'latest'});
          const css = body.flatMap(n => n.declarations || []).find(n => n.id.name === '$$css');
          const sheet = css?.init.properties.find(n => n.key.name === 'code')?.value.value;
          if (!sheet) throw new Error('Missing stylesheet for ' + path);
          rules.push(sheet);
        }
        if (rules.length) styles.set(relative('.', path), rules.join('\n'));
        return {contents: code.replace(inject, '')};
      });
    }
  }]
});
for (const [file, output] of Object.entries(metafile.outputs)) {
  if (!file.endsWith('.js')) continue;
  for (const input of Object.keys(output.inputs)) {
    if (styles.has(input)) appendFileSync(join(out, 'snow.css'), '\n' + styles.get(input));
  }
}

const notices = [
  '@snowui-design-system/components/LICENSE',
  '@snowui-design-system/components/THIRD_PARTY_NOTICES.md',
  '@snowui-design-system/resources/PACKAGE_LICENSE.md',
  '@snowui-design-system/resources/THIRD_PARTY_NOTICES.md',
  'svelte/LICENSE.md'
];
writeFileSync(join(out, 'snow.txt'), notices.map(path =>
  path + '\n\n' + readFileSync(join('node_modules', path), 'utf8')).join('\n\n'));
