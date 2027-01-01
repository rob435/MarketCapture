// What Tardis's own client makes of a venue's live streams, one normalized message a line, for
// `market-tape parity` (market_tape/parity.py) to hold a recorder's tape to. It needs no key.
//
//   node tools/tardis_live.mjs PACKAGE EXCHANGE SYMBOL,SYMBOL SECONDS OUT [TYPE,TYPE]
//
// PACKAGE is an installed `tardis-dev` npm package (written against 21.0.2, which needs Node 24); it is
// never committed. TYPE is one of `normalizers` below; all of them by default. Leave `book_change` out
// where the venue's REST refuses this host: the client bases a Binance book on a snapshot from it, and
// drops its connection when there is none.
import { createWriteStream } from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const [root, exchange, symbols, seconds, out, types] = process.argv.slice(2)
const tardis = await import(pathToFileURL(path.resolve(root, 'dist/index.js')))
const normalizers = {
  trade: tardis.normalizeTrades,
  book_change: tardis.normalizeBookChanges,
  book_ticker: tardis.normalizeBookTickers,
  derivative_ticker: tardis.normalizeDerivativeTickers,
  liquidation: tardis.normalizeLiquidations
}
const wanted = (types?.split(',') ?? Object.keys(normalizers)).filter((type) => {
  try {
    normalizers[type](exchange, new Date())
    return true
  } catch (error) {
    console.error(`${type}: ${error.message}`) // a type the exchange has no mapper for
    return false
  }
})
const file = createWriteStream(out)
const messages = tardis.streamNormalized(
  {
    exchange,
    symbols: symbols.split(','),
    withDisconnectMessages: true,
    onError: (error) => console.error(new Date().toISOString(), error.message)
  },
  ...wanted.map((type) => normalizers[type])
)
// Not the loop's own clock: a stream gone quiet must not keep it past its time.
setTimeout(() => file.end(() => process.exit(0)), Number(seconds) * 1000)
for await (const made of messages) {
  // A Date keeps its microseconds beside it, and JSON would drop them.
  const stamps = {}
  for (const key of ['timestamp', 'localTimestamp', 'fundingTimestamp']) {
    if (made[key] !== undefined) stamps[key] = made[key].valueOf() * 1000 + (made[key].μs ?? 0)
  }
  if (!file.writableEnded) file.write(JSON.stringify({ ...made, ...stamps }) + '\n')
}
