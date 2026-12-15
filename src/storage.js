// The relay's small state for the self-hosted server: one JSON file, rewritten atomically on every change.
// Same methods as the Durable Object storage the relay uses on Cloudflare: get, put, delete, list({prefix}).

import fs from "node:fs";
import path from "node:path";

export class FileStorage {
  constructor(file) {
    this.file = file;
    this.data = new Map();
    try {
      this.data = new Map(Object.entries(JSON.parse(fs.readFileSync(file, "utf8"))));
    } catch (err) {
      if (err.code !== "ENOENT") console.warn(`[storage] could not read ${file}, starting empty: ${err.message}`);
    }
  }

  flush() {
    fs.mkdirSync(path.dirname(this.file), { recursive: true });
    const tmp = `${this.file}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(Object.fromEntries(this.data)), { mode: 0o600 });
    fs.renameSync(tmp, this.file);
  }

  async get(key) {
    return structuredClone(this.data.get(key));
  }

  async put(key, value) {
    this.data.set(key, structuredClone(value));
    this.flush();
  }

  async delete(keys) {
    for (const k of [keys].flat()) this.data.delete(k);
    this.flush();
  }

  async list({ prefix = "" } = {}) {
    return new Map([...this.data].filter(([k]) => k.startsWith(prefix)).map(([k, v]) => [k, structuredClone(v)]));
  }
}
