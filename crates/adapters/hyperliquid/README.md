# OKX NT Community: `nautilus-hyperliquid`

This source crate is part of [OKX NT Community](../../../README.md), maintained independently by silarin.

Neither Nautech Systems Pty Ltd nor the official NautilusTrader project is affiliated with this fork,
endorses it, or provides support for it. Use [this fork's issues](https://github.com/silarin/okx-nt-community/issues)
for questions about the changes maintained here.

[NautilusTrader](https://nautilustrader.io) adapter for the Hyperliquid decentralized exchange.

The `nautilus-hyperliquid` crate provides client bindings (HTTP & WebSocket) and data
models for the official **Hyperliquid API**.

Market data and trading cover perpetual futures, HIP-3 builder-deployed perpetuals, spot markets,
and experimental HIP-4 outcome markets. See the integration guide's
[product support table](https://nautilustrader.io/docs/nightly/integrations/hyperliquid/#product-support)
for support levels and validation limits.

The official Hyperliquid API reference can be found at
<https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api>.

## Upstream NautilusTrader

[NautilusTrader](https://nautilustrader.io) is an open-source, production-grade, Rust-native trading engine
with a deterministic, event-driven architecture for multi-asset, multi-venue systems.

The system spans research, simulation, and live execution, providing research-to-live semantic parity.

## Configuration

See the [integration guide](../../../docs/integrations/hyperliquid.md) for client settings,
credentials, and connection setup.

## Feature flags

Feature flags control code inclusion for Rust builds and Python bindings:

- `arrow`: Enables Apache Arrow data support.
- `examples`: Enables the crate's example binaries.
- `extension-module`: Builds as a Python extension module.
- `high-precision` (default): Enables
  [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
  to use 128-bit value types.
- `python`: Enables Python bindings from [PyO3](https://pyo3.rs).

## Integrator attribution

Mainnet orders include NautilusTrader's builder address at a zero fee rate by default.
These orders require a one-time builder-fee approval. Testnet and vault orders omit the builder.

See [attribution details](../../../docs/integrations/hyperliquid.md#builder-code-attribution).

## Documentation

- [Upstream Rust API reference](https://docs.rs/nautilus-hyperliquid)
- [Upstream integration guide](../../../docs/integrations/hyperliquid.md)
- [Rust examples](examples/)
- [Python examples](../../../examples/live/hyperliquid/)

## License

The source code for NautilusTrader is available on GitHub under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

---

Upstream NautilusTrader™ is developed and maintained by Nautech Systems, a technology
company specializing in the development of high-performance trading systems.
For more information, visit <https://nautilustrader.io>.

Use of this software is subject to the [Disclaimer](https://nautilustrader.io/legal/disclaimer/).

© 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
