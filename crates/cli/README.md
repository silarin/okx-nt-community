# OKX NT Community: `nautilus-cli`

This source crate is part of [OKX NT Community](../../README.md), maintained independently by silarin.

Neither Nautech Systems Pty Ltd nor the official NautilusTrader project is affiliated with this fork,
endorses it, or provides support for it. Use [this fork's issues](https://github.com/silarin/okx-nt-community/issues)
for questions about the changes maintained here.

Command-line interface and tools for [NautilusTrader](https://nautilustrader.io).

The `nautilus-cli` crate provides a command-line interface for managing and
operating NautilusTrader installations. It includes tools for database management,
system configuration, and operational utilities:

- Database initialization and management commands.
- PostgreSQL schema setup and maintenance.
- Configuration validation and setup utilities.
- System administration and operational tools.

The `nautilus-blockchain` binary provides block sync, DEX pool discovery, and pool analysis.
Build it from the `nautilus-blockchain` crate with the `hypersync` feature.

## Feature flags

- `high-precision`: Builds catalog migration with 128-bit fixed-point values and up to 16 decimal
  places. The published `nautilus` binary enables this feature.

## Upstream NautilusTrader

[NautilusTrader](https://nautilustrader.io) is an open-source, production-grade, Rust-native
engine for multi-asset, multi-venue trading systems.

The system spans research, deterministic simulation, and live execution within a single
event-driven architecture, providing research-to-live semantic parity.

## Documentation

For the upstream API reference, see [the upstream docs](https://docs.rs/nautilus-cli) for more detailed usage.

## License

The source code for NautilusTrader is available on GitHub under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

---

Upstream NautilusTrader™ is developed and maintained by Nautech Systems, a technology
company specializing in the development of high-performance trading systems.
For more information, visit <https://nautilustrader.io>.

Use of this software is subject to the [Disclaimer](https://nautilustrader.io/legal/disclaimer/).

© 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
