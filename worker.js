"use strict";
importScripts("./wasm_exec.js");
self.onmessage = async ({ data }) => {
  try {
    const go = new Go();
    go.argv = ["relay", String(data.a), String(data.b), data.retry ? "retry" : "normal"];
    const response = await fetch("./relay.wasm.gz");
    if (!response.ok) throw new Error("Module unavailable");
    const file = new Uint8Array(await response.arrayBuffer());
    const bytes = file[0] === 0x1f && file[1] === 0x8b
      ? await new Response(new Blob([file]).stream().pipeThrough(new DecompressionStream("gzip"))).arrayBuffer()
      : file;
    const { instance } = await WebAssembly.instantiate(bytes, go.importObject);
    await go.run(instance);
  } catch {
    self.postMessage({ event: "error" });
  }
};
