# TradFi 合约的 K 线流选择（2026-12-01）

## 结论

- `<pair>_perpetual@continuousKline_<interval>` 不推 TradFi 合约（`contractType=TRADIFI_PERPETUAL`），一帧都没有。
- TradFi 要用 `<pair>_tradifi_perpetual@continuousKline_<interval>`。它的收盘 K 线比普通流 `<symbol>@kline_<interval>` 早约 2.9 s 到达。
- 两路的收盘 K 线逐字段一致，同时订阅时慢的一路在 `KlineSet.commit` 里不算 final 修订，不会让 bulk 缓存失效。

因此合约服务对 TradFi 合约在原主题之外追加订阅 `_tradifi_perpetual@continuousKline`（见 `update.md`）。

## 方法

本机 Node 24 直连 `wss://fstream.binance.com/market/ws`（与生产配置相同），订阅 exchangeInfo 中全部 248 个状态为 TRADING 的 TradFi 合约的 1m 流，另取 8 个主流加密货币合约对照。延迟 = 本机收到 `x=true` 帧的时刻 − (`k.T` + 1)，含本机到 Binance 的网络时间和本机时钟偏差，只适合横向比较。

## 结果

150 秒，2 个分钟边界：

| 流 | 帧数 | 收盘条数 | p50 ms | p90 ms | max ms |
|---|---|---|---|---|---|
| TradFi `_tradifi_perpetual@continuousKline` | 6519 | 496 | 292 | 298 | 300 |
| TradFi `@kline` | 6409 | 496 | 3183 | 3192 | 3195 |
| TradFi `_perpetual@continuousKline` | 0 | 0 | – | – | – |
| 加密 `_perpetual@continuousKline` | 1361 | 16 | 290 | 298 | 300 |
| 加密 `@kline` | 1354 | 16 | 881 | 3177 | 3181 |

另一轮 130 秒：496 对 TradFi 收盘 K 线（同 symbol、同 openTime）的 o/h/l/c/v/n/q/V/Q/T 全部相同，0 条不同。

## 未验证

- 只测了 1m。1h、1d 的边界未测，标为"线上待验"。
- 加密货币普通流的 p90 也约 3.2 s，与本改动无关；需要更快时可以按周期开启 `useContinuousKlineStream`。
