// Run inside the disk reader with its normal credentials and volume mounts.
const fs = require("node:fs");
const path = require("node:path");

const keys = JSON.parse(fs.readFileSync(0, "utf8"));
if (!Array.isArray(keys)) throw new Error("Expected the retained file inventory");
for (const key of keys) {
  const file = path.join(process.argv[1], key);
  try {
    fs.closeSync(fs.openSync(file, "r"));
  } catch (error) {
    throw new Error(`Cannot read retained file ${key} (${error.code}). Check the reader's volume permissions and retry cutover.`);
  }
}
