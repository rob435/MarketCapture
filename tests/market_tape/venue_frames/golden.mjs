// What Tardis's own client makes of a venue's frames (market_tape/venues/README.md), one normalized message a line.
//
//   node golden.mjs PACKAGE EXCHANGE FRAMES > FRAMES_WITHOUT_SUFFIX.tardis.jsonl
//
// PACKAGE is an unpacked `tardis-dev` npm package, made with 20.1.1; it is never committed. A line whose `expect` is
// "none" or "raises" is not fed: Tardis's mappers assume a frame they can read.
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const [root, exchange, frames] = process.argv.slice(2)
const mappers = await import(pathToFileURL(path.resolve(root, 'dist/mappers/index.js')))
const received = Date.UTC(2026, 11, 26, 12)
const normalizers = [
  mappers.normalizeBookChanges,
  mappers.normalizeBookTickers,
  mappers.normalizeTrades,
  mappers.normalizeDerivativeTickers,
  mappers.normalizeLiquidations
].flatMap((normalize) => {
  try {
    return [normalize(exchange, new Date(received))]
  } catch {
    return [] // a type the exchange has no mapper for
  }
})

readFileSync(frames, 'utf8')
  .split('\n')
  .filter((line) => line !== '')
  .forEach((line, index) => {
    const entry = JSON.parse(line)
    const message = entry.tardis ?? (entry.frame !== undefined && (entry.expect ?? 'rows') === 'rows' ? JSON.parse(entry.frame) : undefined)
    if (message === undefined) return
    for (const mapper of normalizers) {
      if (!mapper.canHandle(message)) continue
      for (const made of mapper.map(message, new Date(received + index)) ?? []) {
        // A Date keeps its microseconds beside it, and JSON would drop them.
        const stamps = {}
        for (const key of ['timestamp', 'localTimestamp', 'fundingTimestamp']) {
          if (made[key] !== undefined) stamps[key] = made[key].valueOf() * 1000 + (made[key].μs ?? 0)
        }
        process.stdout.write(JSON.stringify({ ...made, ...stamps }) + '\n')
      }
    }
  })
