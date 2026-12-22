// Globals available both in Cloudflare Workers and in Node.js 20+ (plus the Workers-only WebSocketPair).
const names = ["console", "fetch", "Request", "Response", "ReadableStream", "Headers", "URL", "URLSearchParams", "crypto", "TextEncoder",
  "TextDecoder", "atob", "btoa", "setTimeout", "clearTimeout", "setInterval", "clearInterval", "structuredClone",
  "queueMicrotask", "AbortController", "FormData", "Blob", "WebSocketPair", "process", "Buffer"];
export default Object.fromEntries(names.map((n) => [n, "readonly"]));
