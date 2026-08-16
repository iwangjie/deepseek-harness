// Top-level await that never settles until the test releases it: importing
// this module hangs the mount — the pathological composition the mount
// deadline bounds — while staying teardown-safe.
export const name = 'hangs-tla'
await new Promise((resolve) => { globalThis.__dshHangRelease = resolve })
