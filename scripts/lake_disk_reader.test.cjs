// Exercise the same node -e invocation as the Cube container.
const { strict: assert } = require("node:assert");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");
const probe = fs.readFileSync(path.join(__dirname, "lake_disk_reader.cjs"), "utf8");

test("a retained file inaccessible to the deployed reader blocks rollback", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lake-reader-"));
  try {
    fs.chmodSync(dir, 0o755);
    fs.writeFileSync(path.join(dir, "original"), "data", { mode: 0o644 });
    const copy = path.join(dir, "copied");
    fs.writeFileSync(copy, "data", { mode: 0o600 });
    const root = process.getuid() === 0;
    if (!root) fs.chmodSync(copy, 0);
    const read = (input) => spawnSync(process.execPath, ["-e", probe, dir], {
      input, encoding: "utf8", ...(root ? { uid: 65534, gid: 65534 } : {}),
    });
    assert.equal(read('["original"]').status, 0);
    const denied = read('["original","copied"]');
    assert.equal(denied.status, 1);
    assert.match(denied.stderr, /Cannot read retained file copied \(EACCES\)/);
    assert.equal(read("").status, 1);
    fs.chmodSync(copy, 0o644);
    assert.equal(read('["original","copied"]').status, 0);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
