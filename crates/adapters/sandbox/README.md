# OKX NT Community: `nautilus-sandbox`

This source crate is part of [OKX NT Community](../../../README.md), maintained independently by silarin.

Neither Nautech Systems Pty Ltd nor the official NautilusTrader project is affiliated with this fork,
endorses it, or provides support for it. Use [this fork's issues](https://github.com/silarin/okx-nt-community/issues)
for questions about the changes maintained here.

[NautilusTrader](https://nautilustrader.io) sandbox execution adapter for paper trading.

The `nautilus-sandbox` crate provides a simulated execution client that uses the
`OrderMatchingEngine` to simulate order execution against live market data. This enables
paper trading and strategy testing in real-time without actual order execution on exchanges.

## NautilusTrader

[NautilusTrader](https://nautilustrader.io) is an open-source, production-grade, Rust-native trading engine
with a deterministic, event-driven architecture for multi-asset, multi-venue systems.

The system spans research, simulation, and live execution, providing research-to-live semantic parity.

## Features

- Paper trading against live market data from any data source.
- Matching against `OrderBookDepth` snapshots using the configured `book_type`.
- Full order matching simulation using the production-grade `OrderMatchingEngine`.
- Support for all order types (market, limit, stop, etc.).
- Configurable fill models, fee models, queue-position tracking, and liquidity consumption.
- Account balance and position tracking.
- Support for both cash and margin account types.

For L1 books with `bar_execution=true`, only externally aggregated time bars drive matching.
The sandbox logs a warning and skips external non-time bars for execution; subscribers still receive them.

For `L2_MBP` and `L3_MBO`, feed each instrument with deltas or depth snapshots, not both.
Each depth snapshot replaces the book, so mixing the streams can drop current levels or restore stale liquidity.

## Configuration

See [sandbox configuration](../../../docs/concepts/backtesting/trade-execution.md#sandbox-configuration)
for matching-engine settings and the [Python example](../../../examples/live/sandbox/exec_tester.py)
for node setup.

## Feature flags

Feature flags control code inclusion for Rust builds and Python bindings:

- `example-databento`: Enables the Databento example binary.
- `extension-module`: Builds as a Python extension module.
- `high-precision` (default): Enables
  [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
  to use 128-bit value types.
- `python`: Enables Python bindings from [PyO3](https://pyo3.rs).

## Documentation

- [Upstream Rust API reference](https://docs.rs/nautilus-sandbox)
- [Sandbox configuration](../../../docs/concepts/backtesting/trade-execution.md#sandbox-configuration)
- [Rust examples](examples/)
- [Python examples](../../../examples/live/sandbox/)

## License

The source code for NautilusTrader is available on GitHub under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

---

Upstream NautilusTrader™ is developed and maintained by Nautech Systems, a technology
company specializing in the development of high-performance trading systems.
For more information, visit <https://nautilustrader.io>.

Use of this software is subject to the [Disclaimer](https://nautilustrader.io/legal/disclaimer/).

© 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
