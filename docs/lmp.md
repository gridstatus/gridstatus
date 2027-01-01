---
file_format: mystnb
kernelspec:
  name: python3
---

# LMP Pricing Data

Each ISO offers different LMP markets. Each market has its own method, named for the market and its interval

```{code-cell}
import gridstatus
nyiso = gridstatus.NYISO()
nyiso.get_lmp_real_time_5_min("today")
```

And here is querying the CAISO day-ahead market, then keeping the three trading hubs

```{code-cell}
caiso = gridstatus.CAISO()
day_ahead_lmp = caiso.get_lmp_day_ahead_hourly("today")
trading_hubs = ["TH_NP15_GEN-APND", "TH_SP15_GEN-APND", "TH_ZP26_GEN-APND"]
day_ahead_lmp[day_ahead_lmp["Location"].isin(trading_hubs)]
```

You can see what markets are available by accessing the `markets` property of an ISO. For example

```{code-cell}
caiso.markets
```
