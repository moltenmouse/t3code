#!/usr/bin/env node
// Checks AIVA_PATCHES.md against the code: the files its patch rows name, and apps/server/src/aiva's files.
// A row's backticked .ts/.tsx/.mjs/.cjs names must be tracked files (a full path, or a path's end);
// names just after "aiva-core" or "old Aiva", and dropped patches' rows, are skipped. Each file in
// apps/server/src/aiva, tests aside, must be named somewhere in the document.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";

const root = process.env.AIVA_REPO_ROOT || process.cwd();
const text = NodeFS.readFileSync(`${root}/AIVA_PATCHES.md`, "utf8");
const files = NodeChildProcess.execFileSync(
  "git",
  ["ls-files", "-z", "--", "apps", "packages", "scripts"],
  {
    cwd: root,
    encoding: "utf8",
    maxBuffer: 256 * 1024 * 1024,
  },
)
  .split("\0")
  .filter(Boolean);
const fileSet = new Set(files);

const named = (token) => fileSet.has(token) || files.some((file) => file.endsWith(`/${token}`));
const codeName = /^[\w.@/-]+\.(?:ts|tsx|mjs|cjs)$/;

const problems = [];
let rows = 0;
let checked = 0;
for (const line of text.split("\n")) {
  const row = /^\|\s*(P\d+[^|]*?)\s*\|(.*)$/.exec(line);
  if (!row) continue;
  rows++;
  const [, patch, rest] = row;
  if (/^\*\*Dropped\b/i.test(rest.trim())) continue;
  for (const match of rest.matchAll(/`([^`]+)`/g)) {
    const token = match[1];
    if (!codeName.test(token)) continue;
    const before = rest.slice(Math.max(0, match.index - 30), match.index);
    if (/(?:aiva-core|old Aiva)(?: \w+)?\W{0,4}$/i.test(before)) continue;
    checked++;
    if (!named(token)) problems.push(`${patch}: \`${token}\` isn't in the repo`);
  }
}
if (rows === 0) problems.push("AIVA_PATCHES.md: no patch rows (`| P<n> | …`) found");

const ours = files.filter(
  (file) => /^apps\/server\/src\/aiva\/[^/]+\.tsx?$/.test(file) && !/\.test\.tsx?$/.test(file),
);
for (const file of ours) {
  const base = file.slice("apps/server/src/aiva/".length);
  if (!text.includes(base)) problems.push(`${file}: not named in AIVA_PATCHES.md`);
}

console.log(
  `${rows} patch rows, ${checked} file names checked, ${ours.length} files (tests aside) in apps/server/src/aiva.`,
);
if (problems.length) {
  console.log(`${problems.length} problem${problems.length === 1 ? "" : "s"}:`);
  for (const problem of problems) console.log(`- ${problem}`);
  process.exit(1);
}
console.log("AIVA_PATCHES.md matches the code.");
