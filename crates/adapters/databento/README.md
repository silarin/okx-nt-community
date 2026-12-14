# OKX NT Community: `nautilus-databento`

This source crate is part of [OKX NT Community](../../../README.md), maintained independently by silarin.

Neither Nautech Systems Pty Ltd nor the official NautilusTrader project is affiliated with this fork,
endorses it, or provides support for it. Use [this fork's issues](https://github.com/silarin/okx-nt-community/issues)
for questions about the changes maintained here.

[NautilusTrader](https://nautilustrader.io) adapter for [Databento](https://databento.com).

The `nautilus-databento` crate provides live and historical market data across venues and asset classes
through Databento's official Rust client. It loads Databento Binary Encoding (DBN) files, decodes
market events and instrument definitions into Nautilus types, and supports live-node integration
and optional Python bindings. It provides no order execution.

The official Databento API reference can be found at <https://databento.com/docs>.

## Upstream NautilusTrader

[NautilusTrader](https://nautilustrader.io) is an open-source, production-grade, Rust-native trading engine
with a deterministic, event-driven architecture for multi-asset, multi-venue systems.

The system spans research, simulation, and live execution, providing research-to-live semantic parity.

## Configuration

See the [integration guide](../../../docs/integrations/databento.md) for client settings,
credentials, and connection setup.

## Feature flags

Feature flags control code inclusion for Rust builds and Python bindings:

- `arrow`: Enables Apache Arrow data support.
- `extension-module`: Builds as a Python extension module.
- `high-precision` (default): Enables
  [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
  to use 128-bit value types.
- `live` (default): Enables live data functionality, including the `data`, `factories`, and `live` modules.
- `python`: Enables Python bindings from [PyO3](https://pyo3.rs).

## Documentation

- [Upstream Rust API reference](https://docs.rs/nautilus-databento)
- [Upstream integration guide](../../../docs/integrations/databento.md)
- [Rust examples](examples/)
- [Python examples](../../../examples/live/databento/)

## License

The source code for NautilusTrader is available on GitHub under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

---

Upstream NautilusTrader™ is developed and maintained by Nautech Systems, a technology
company specializing in the development of high-performance trading systems.
For more information, visit <https://nautilustrader.io>.

Use of this software is subject to the [Disclaimer](https://nautilustrader.io/legal/disclaimer/).

© 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
