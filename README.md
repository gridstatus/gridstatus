<p align="center">
<img width=75% src="https://raw.githubusercontent.com/gridstatus/gridstatus/main/gridstatus-header.png" alt="gridstatus logo" />
</p>

<p align="center">
    <a href="https://github.com/gridstatus/gridstatus/actions/workflows/tests-pr.yaml?query=branch%3Amain" target="_blank">
        <img src="https://github.com/gridstatus/gridstatus/actions/workflows/tests-pr.yaml/badge.svg?branch=main" alt="Tests" />
    </a>
    <a href="https://codecov.io/gh/gridstatus/gridstatus" target="_blank">
        <img src="https://codecov.io/gh/gridstatus/gridstatus/branch/main/graph/badge.svg" alt="Code Coverage"/>
    </a>
    <a href="https://badge.fury.io/py/gridstatus" target="_blank">
        <img src="https://badge.fury.io/py/gridstatus.svg?maxAge=2592000" alt="PyPI version">
    </a>
</p>

`gridstatus` is an open source Python library, maintained by [Grid Status](https://www.gridstatus.io/), that fetches electricity market data directly from North American independent system operators (ISOs), regional transmission organizations (RTOs), and the U.S. EIA and EPA.

<table>
  <tr>
    <td>
      ⚡ <strong>Have you considered our <a href="https://www.gridstatus.io/api">Hosted API</a>?</strong><br>
      It provides a consistent schema across markets, a maintained historical archive, and server-side filtering. Python users can query it with <a href="https://github.com/gridstatus/gridstatusio"><code>gridstatusio</code></a>; other languages can use the REST API directly.
    </td>
  </tr>
</table>

## Contents

- [Open source `gridstatus` vs. the hosted Grid Status API](#open-source-gridstatus-vs-the-hosted-grid-status-api)
- [Installation](#installation)
- [Getting started](#getting-started)
- [What's available](#whats-available)
- [MCP server for AI assistants](#mcp-server-for-ai-assistants)
- [Resources and help](#resources--help)

## Open source `gridstatus` vs. the hosted Grid Status API

Choose between the open source library and the hosted Grid Status API based on how you want to access and work with the data:

| Open source `gridstatus` | Hosted [Grid Status API](https://www.gridstatus.io/api) and [`gridstatusio`](https://github.com/gridstatus/gridstatusio) |
|--------------------------|-----------------------------------------------------------------------------------------------------------------------|
| Minimally processed data fetched directly from ISO, EIA, and EPA sources | Hosted data with consistent column names, timestamp formats, and DST handling |
| Python library with source-specific integrations and fields | Single REST API with a Python client |
| No Grid Status account; most datasets require no API key | Grid Status API key with free and paid plans |
| Historical availability depends on each source's retention policy | Historical data queryable immediately |
| Filtering capabilities vary by source | Consistent server-side filtering by time, columns, and row values |

## Installation

`gridstatus` supports Python 3.11+. Install with uv or pip:

```bash
uv pip install gridstatus
# or
pip install gridstatus
```

Some sources require credentials, such as an EIA API key or ERCOT API username and password. See [.env.template](https://github.com/gridstatus/gridstatus/blob/main/.env.template) for the full list and supported environment variables.

## Getting started

```python
from gridstatus import CAISO, NYISO, Ercot, list_isos

# See the ISO classes exposed by the discovery helper
list_isos()

# Pick an ISO and pull a dataset for the current day
caiso = CAISO()
fuel_mix = caiso.get_fuel_mix("today")

# Pass a start and an end to get a range of days
load = caiso.get_load(start="2024-06-01", end="2024-06-03")

# Source-specific methods expose other datasets and market intervals
day_ahead_hourly_lmp = caiso.get_lmp_day_ahead_hourly("today")
real_time_5_min_lmp = NYISO().get_lmp_real_time_5_min("today")
settlement_point_prices = Ercot().get_spp(
    "today",
    market="DAY_AHEAD_HOURLY",
    location_type="Trading Hub",
)

print(fuel_mix.head())
```

Most dataset methods return pandas DataFrames, with timezone-aware columns for time-indexed data; columns vary by method and source. Date arguments accept `"today"`, an ISO-8601 string (`"2024-06-01"`), a `pd.Timestamp`, or a `(start, end)` range — **interpreted in the ISO's own local timezone**. A few methods that return the current state also accept `"latest"`. How far back a method goes depends on how long its source keeps the data.

## What's available

Available data includes load, fuel mix, forecasts, locational marginal prices (LMPs), storage, ancillary services, interconnection queues, and more. Coverage and historical availability vary by source.

- **ISOs / RTOs / grids:** CAISO, ERCOT, PJM, MISO, SPP, NYISO, ISO-NE, IESO, and AESO, plus the U.S. EIA and EPA.
- **Datasets (vary by ISO):** fuel mix, load (demand), load forecasts, locational marginal prices (LMP, day-ahead & real-time), storage, ancillary-service prices, interconnection queues, and more.

The exact dataset coverage per ISO is documented in the [API reference](https://opensource.gridstatus.io/).

## MCP server for AI assistants

Grid Status hosts an [MCP](https://modelcontextprotocol.io) server that gives AI assistants and coding agents, such as Claude, Codex, Cursor, and VS Code, access to the hosted Grid Status data. It serves the [hosted API](https://www.gridstatus.io/api) data, not this library. There's nothing to install and no API key: your client signs in with a Grid Status account, free or paid.

```text
https://api.gridstatus.io/mcp
```

In Claude Code, for example, add it and then run `/mcp` to sign in:

```bash
claude mcp add --transport http --scope user gridstatus https://api.gridstatus.io/mcp
```

Setup steps for each client are in the [MCP server docs](https://docs.gridstatus.io/developers/ai-agents/mcp-server).

## Resources & help

- **Open source:** [API reference and examples](https://opensource.gridstatus.io/) · [Changelog](https://github.com/gridstatus/gridstatus/blob/main/CHANGELOG.md) · [Contributing](https://github.com/gridstatus/gridstatus/blob/main/CONTRIBUTING.md)
- **Hosted API:** [data catalog](https://www.gridstatus.io/datasets) · [OpenAPI spec](https://api.gridstatus.io/openapi.json) · [docs assistant](https://docs.gridstatus.io/)
- **Support:** Open a [GitHub issue](https://github.com/gridstatus/gridstatus/issues) for questions or bugs. Grid Status support is primarily focused on hosted API users, but we'll do our best to help with open source issues.
