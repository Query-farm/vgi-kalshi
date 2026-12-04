<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Kalshi Prediction Markets, Order Books, Candlesticks and Trades in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-kalshi/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-kalshi/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-kalshi/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-kalshi?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/kalshi/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-kalshi</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Kalshi](https://kalshi.com) prediction-market data as ordinary DuckDB tables: markets,
order books, candlesticks, trades, events, and the series catalog. Kalshi's market-data
surface is public, so no credentials are needed. The worker is read-only: with a Kalshi API key
it can also read the key holder's own account (`margin_*` for perps, `portfolio_*` for event
contracts), as signed GETs of a fixed allowlist. Order entry is never exposed.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/kalshi/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'kalshi' AS kalshi (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-kalshi@v1.6.0 vgi-kalshi'
);

-- The series catalog returns the whole exchange in one response.
SELECT count(*) > 1000 FROM kalshi.main.series;

-- The `series` table and the `all_series` function behind it are the same
-- rows.
SELECT (SELECT count(*) FROM kalshi.main.series) = (
  SELECT count(*) FROM kalshi.main.all_series()
);

-- Every market row is stamped with the series it was fetched from.
SELECT bool_and(series_ticker = 'KXBTCD')
FROM (SELECT series_ticker FROM kalshi.main.markets('KXBTCD') LIMIT 200);
```

## Documentation

- **[Orchard: Kalshi Prediction Markets, Order Books, Candlesticks and Trades](https://query.farm/products/orchard/connectors/kalshi/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/kalshi/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
