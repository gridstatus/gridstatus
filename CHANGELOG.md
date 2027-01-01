# Changelog

## v.Next

### Fixes

#### AESO
* `get_load` and `get_load_forecast` raise `NoDataFoundException` instead of `KeyError` for dates without data.
* `get_load_forecast` returns a 7 AM `Publish Time` on the days clocks change. It was 8 AM in spring and 6 AM in fall.
* `get_system_marginal_price` stops at the current minute when `end` is in the future, instead of repeating the last price through `end`.
* `get_system_marginal_price` starts at the requested time instead of midnight when given a range.
* `get_pool_price` returns `Rolling 30 Day Average Pool Price` as a number instead of text.
* Historical wind and solar generation and forecasts (before April 2025) return values of 1,000 MW and above, which were missing because the files write them with a thousands separator.
* Historical wind and solar generation and forecasts exclude the interval that starts at `end`.
* `get_wind_hourly`, `get_solar_hourly`, `get_wind_forecast_7_day` and `get_solar_forecast_7_day` return one day for a single historical date, instead of everything after it.
* Wind and solar methods raise `NotSupported` for an unsupported date range instead of `ValueError: No objects to concatenate`.
* `get_generator_outages_hourly` honors times of day in a date range.
* `get_transmission_outages` accepts a tuple of dates, and raises `NoDataFoundException` when no report was published.
* `get_wind_forecast_12_hour`, `get_wind_forecast_7_day`, `get_solar_forecast_12_hour` and `get_solar_forecast_7_day` return the latest forecast sorted by `Interval Start`.
* `get_daily_average_pool_price` ends each day at the next local midnight, so `Interval End` is right on the days the clocks change.
* `get_transmission_outages` raises the error when a report in the requested range can't be read, or when the history of older reports can't be followed. It returned the reports it could read as if the range were complete.

#### CAISO
* OASIS methods no longer treat a data file as an error answer when its compressed bytes happen to contain `.xml`, which lost about one all-nodes LMP file in a thousand, such as HASP LMPs for 2026-12-23 07:00 UTC. An error answer is now recognized by the name of the file in the zip.
* `get_storage_energy_bids_fmm` and `get_storage_energy_bids_ifm` label positive bids `Discharge` and negative bids `Charge`, as CAISO's report does. The labels were reversed.
* `get_curtailed_non_operational_generator_report` returns both 1 AM hours on the day clocks go back, instead of dropping curtailments or raising.
* `get_lmp_day_ahead_hourly` for all nodes splits a date range at local midnight, so a range across a clock change has no duplicate or out-of-range hours.
* `get_tie_flows_real_time` stops at the requested end instead of returning duplicate and later intervals when a range does not start at midnight.
* OASIS methods raise `NoDataFoundException` instead of `KeyError` when OASIS has no data, and raise the HTTP or OASIS error when a request fails, such as on a rate limit.
* `get_edam_wind_solar_forecast` raises `NoDataFoundException` instead of `AttributeError` when OASIS returns no forecast.
* Curtailment, renewables and curtailed generator reports raise `NoDataFoundException` when the report is not published, instead of `BadZipFile` or `ValueError`.
* `get_lmp_hasp_15_min`, `get_lmp_scheduling_point_tie_real_time_5_min` and `get_lmp_scheduling_point_tie_real_time_15_min` return the whole day for a single date instead of its first hour.
* The `CAISO` total in `get_renewables_forecast_dam` and `get_renewables_hourly` sums the NP15, SP15 and ZP26 trading hubs only. It included other balancing areas that OASIS lists as hubs.
* `get_renewables_forecast_dam` returns a 7 AM publish time on the days clocks change.
* Day-ahead, two-day-ahead and seven-day-ahead load forecasts no longer have a publish time one day early after clocks go forward.
* `get_caiso_renewables_report` labels the rolling monthly curtailment with the right months in reports for the 1st of a month, returns the year-to-date monthly curtailment as numbers instead of text, and ends daily curtailment at midnight on the days clocks change.
* `get_curtailment_legacy` returns the right hours on the days clocks change, and curtailment as numbers instead of text.
* `get_storage` returns older dates, whose files hold only the battery total, instead of raising.
* `get_renewables_hourly` no longer misses the first hour of some days.
* `get_oasis_dataset` returns each day of a range once for group datasets such as `schedule_by_tie` and `tie_schedule_day_ahead_hourly`.
* `get_oasis_dataset` parses `public_bids` with `raw_data=False` instead of raising `KeyError`.
* `get_ghg_allowance` ends each day at local midnight on the days clocks change.
* `get_aggregated_generation_outages` and `get_as_prices_real_time_15_min` raise `NoDataFoundException` when there is no data, instead of returning an empty DataFrame, and raise the HTTP or OASIS error when a request fails.
* `get_load`, `get_fuel_mix`, `get_storage` and `get_seven_day_resource_adequacy_outlook` raise `NoDataFoundException` instead of `HTTPError` for dates without a file.
* `get_load` returns 2020-03-08, whose file has values in the hour that the clock change skips, instead of raising `NonExistentTimeError`.
* Twenty-one methods raise `NotSupported` for `"latest"` instead of `AttributeError` or a date parsing error.
* `get_caiso_renewables_report` accepts date strings.
* `get_as_prices` and `get_as_procurement` raise `NoDataFoundException` when OASIS has no data, instead of `KeyError: 'ANC_TYPE'`.

#### EIA
* `get_generators` keeps generators whose `Generator ID` is `NA`, such as the 150 MW Cranberry Point battery, instead of dropping them as missing.
* `get_henry_hub_natural_gas_spot_prices` no longer duplicates and drops rows in ranges longer than one page.
* `get_dataset` works with `frequency="local-hourly"`, which EIA answered with a 500 error.
* `get_daily_spots_and_futures(verbose=True)` no longer prints a logging traceback.
* `get_generators` returns July to November 2015, the first files EIA published, instead of raising `KeyError`.

#### ERCOT
* `get_60_day_sced_disclosure` reads the load resource corrections ERCOT reposted with base points for December 5 to 20, 2025. The first file it posted had none.
* `Ercot.get_hourly_load_post_settlements` no longer swaps the two 1 AM hours on the day clocks go back, returns the hour starting 2022-12-01 00:00, which was missing, and raises `NoDataFoundException` for a year ERCOT has no file for.
* `Ercot.get_rtm_spp` labels energy-weighted load zone prices as `Load Zone Energy Weighted` with an `_EW` location, as `get_spp` does, instead of mixing them with the load zone prices.
* `Ercot.get_dam_price_corrections` supports `DAM_EBLMP`, and `Ercot.get_rtm_price_corrections` supports `RTM_SPLMP`, `RTM_EBLMP`, `RTM_ShadowPrice` and `RTM_SOGPRICE`. They raised `KeyError`.
* `Ercot.get_spp` accepts `error=` like other date range methods.
* `get_60_day_sced_disclosure` returns `AS Capability RRSPF` and `AS Capability RRSFF` for energy storage resources again for operating days from March 29, 2026, when ERCOT renamed the columns.
* `ErcotAPI.get_60_day_sced_disclosure` skips archive documents that repost only some files, such as for 2025-12-07, instead of raising `AssertionError`.
* `ErcotAPI` 60-day DAM and SCED disclosure ranges that span the files ERCOT added on 2025-12-06 no longer raise `KeyError`.
* `ErcotAPI` wind, solar, load forecast by model and resource outage capacity reports published in the repeated hour on the day clocks go back keep their own publish times. Both reports got the same time, and `get_hourly_resource_outage_capacity` dropped them.
* `ErcotAPI.get_as_plan` returns `Publish Time` in US/Central instead of without a time zone.
* `ErcotAPI.get_shadow_prices_dam` no longer includes the end date for dates in the last 90 days.
* `ErcotAPI.get_lmp_by_bus` returns one day when `end` is not given for a recent date, instead of everything since that date.
* `ErcotAPI` methods called with an evening start time and no `end` stop at the next midnight instead of a day later.
* `ErcotAPI.get_as_prices`, `get_as_reports`, `get_as_reports_dam` and `get_as_reports_sced` raise `NoDataFoundException` when ERCOT has no data.
* `ErcotAPI.get_historical_data` with `bulk_download=False` keeps each document with its own post time, retries every document, and works with `read_as_csv=False`.
* `ErcotAPI.hit_ercot_api` uses the same subscription key for every page of results from the energy storage resource API.
* Forty-five `Ercot` methods raise `NotSupported` for `"latest"` instead of `TypeError`, `AttributeError` or a date parsing error.
* `Ercot.get_lmp_by_bus_dam`, `get_mcpc_dam`, `get_shadow_prices_dam` and `get_dam_asdc_aggregated` return the delivery day of a range that ends partway through a day, instead of raising `NoDataFoundException` or leaving it out.
* `Ercot.get_operations_messages` and `Ercot.get_hourly_load_post_settlements` raise `NoDataFoundException` instead of returning an empty DataFrame for a range without data.
* `ErcotAPI.get_shadow_prices_sced` returns the requested hours for dates more than 90 days ago. It returned the hour before the range and missed the last hour.
* `ErcotAPI` daily reports return the operating day for a range that covers part of a day, instead of raising `NoDataFoundException`.
* `ErcotAPI` 60-day disclosures return the requested day when `date` has a time and `end` is not given, instead of the following day.
* `ErcotAPI` ranges that start or end in the repeated 1 AM hour on the day clocks go back return only the requested hour.
* `ErcotAPI` methods raise `NoDataFoundException` instead of returning an empty DataFrame when ERCOT has no rows.
* Every dated `ErcotAPI` method raises `NotSupported` for `"latest"`. Thirteen raised `AttributeError` or `TypeError`.
* `ErcotAPI.get_historical_data` and `ErcotAPI.get_system_load_charging_4_seconds` ask for one day when `end` is not given.
* `ErcotAPI.get_historical_data` with `bulk_download=False` raises when a document still fails after three attempts. It skipped the document and returned the others. A document the archive can't serve, which answers 400, is still skipped.

#### IESO
* `get_outage_transmission_limits` keeps a limit that is in both the 0 to 2 day and the 3 to 34 day file once for each file's `Publish Time`. It kept only the 3 to 34 day file's row, so the half-hourly postings of the 0 to 2 day file were lost.
* `get_fuel_mix` returns only the requested day for a single date more than 90 days ago, instead of every day from it to the end of the year. For those dates it also fills `Other`, which IESO has reported since April 2025, and returns a missing value instead of 0 where the yearly file has no output for a fuel.
* `get_fuel_mix` and `get_generator_report_hourly` include today's hours when `end="today"`.
* `get_resource_adequacy_report` returns the report's own `Last Modified` time for `vintage="latest"` instead of another file's.
* `get_resource_adequacy_report(vintage="all")`, `get_resource_adequacy_report_by_last_modified` and `get_wind_market_participant_forecast(vintage="all")` no longer return the newest version twice.
* The wind and solar forecast methods return versions in publish order for `vintage="all"`, instead of the order their downloads finished.
* `get_lmp_predispatch_hourly_intertie` and `get_lmp_predispatch_hourly_ontario_zonal` treat `end` as exclusive, like the other predispatch methods.
* `get_outage_transmission_limits` returns the 3 to 34 day limits published on the requested date instead of the ones published three days earlier, and returns the 0 to 2 day limits alone before that day's 3 to 34 day file is posted.
* `get_yearly_intertie_actual_schedule_flow_hourly` raises `NoDataFoundException` when IESO has no file for the year or none after `last_modified`.
* Methods that read CSV reports, such as `get_lmp_real_time_5_min`, raise `NoDataFoundException` instead of `HTTPError` when IESO has no file for the date.
* `get_mcp_historical_5_min` and `get_hoep_historical_hourly` return only the requested range when `end` is given, instead of the whole year.
* `get_mcp_historical_5_min` returns 2010 to 2017 instead of raising. Those files write prices with a thousands separator.
* `get_hoep_historical_hourly` returns numbers instead of text for years with prices of 1,000 or more.
* `get_mcp_historical_5_min`, `get_hoep_historical_hourly` and `get_resource_adequacy_report` raise `NotSupported` for `"latest"`.
* Adequacy, wind and solar forecast and shadow price methods raise `NoDataFoundException` when IESO has no file, instead of `FileNotFoundError` or `ValueError`.
* `get_hoep_real_time_hourly` raises `NoDataFoundException` when IESO has no file.
* `get_fuel_mix` leaves out the hour starting at `end` for dates more than 90 days ago, as it does for recent dates.
* `get_lmp_predispatch_hourly`, `get_lmp_predispatch_hourly_virtual_zonal`, `get_lmp_predispatch_hourly_intertie`, `get_lmp_predispatch_hourly_ontario_zonal`, the four solar and wind forecast methods with `vintage="all"`, `get_shadow_prices_real_time_5_min` and `get_shadow_prices_day_ahead_hourly` raise the error when one of the listed files fails. They logged it and returned the other files, so a publication went missing without an error.
* `get_resource_adequacy_report` with `vintage="all"` retries a file whose connection drops and raises when a file fails. The retry asked for the same failed result again, and the file was then skipped.
* `get_resource_adequacy_report_by_last_modified` raises when a report can't be fetched or parsed instead of skipping it and returning the later reports.
* `get_load_zonal_5_min` and `get_load_zonal_hourly` read a range that reaches a year whose file IESO has posted with a header and no rows (the 5-minute file on January 1). It raised `UFuncTypeError`.

#### ISONE
* `ISONE.get_load_forecast` returns both days on the day clocks go back, returns each hour of a range once, and excludes the end date.
* `ISONE.get_energy_offers_day_ahead`, `ISONE.get_lmp_day_ahead_hourly` and `ISONE.get_reserve_zone_prices_designations_real_time_5_min_final` raise `NoDataFoundException` for a report ISO-NE has not published.
* Eight `ISONEAPI` load, demand, fuel mix and capacity forecast methods raise `NoDataFoundException` instead of `KeyError` when ISO-NE has no data for the day.
* `ISONEAPI.get_fuel_mix` and `ISONEAPI.get_marginal_fuel_type` return rows in time order on the day clocks go back.
* `ISONEAPI.get_fcm_reconfiguration_annual` returns each commitment period in a range once, and raises `NoDataFoundException` when there are no auctions.
* `ISONE.get_btm_solar`, `ISONE.get_load_forecast` and `ISONEAPI.get_morning_report` raise `NotSupported` for `"latest"`.
* `ISONEAPI` logs a warning when it is rate limited instead of printing a logging error.
* `ISONEAPI.get_location_by_id` raises `NoDataFoundException` for an unknown location ID instead of `HTTPError`.
* `ISONEAPI.get_capacity_forecast_7_day` ends each day at the next local midnight, so `Interval End` is right on the days the clocks change.
* `get_lmp_real_time_5_min` raises the error when one of a day's four-hour files fails to download for a reason other than not being published yet (404). It returned the day with four hours missing.

#### MISO
* `get_lmp_real_time_5_min_final` reads MISO's interval label as the interval end. `Interval Start` and `Interval End` were five minutes late.
* `get_subregional_power_balance_constraints_day_ahead_hourly` reads MISO's hour label as the interval start. Intervals were one hour early.
* `get_lmp_real_time_5_min_final` takes `Location Type` from the day-ahead prices of the first and last day of the prices. It used today's file, so nodes retired since had no type.
* `get_binding_constraints_real_time_yearly_historical` returns five-minute intervals and numeric shadow prices instead of one-hour intervals and text.
* `get_binding_constraints_day_ahead_yearly_historical` reads MISO's yearly files instead of raising `ParserError`.
* Hourly LMP methods return intervals on the hour, and generation outage methods set `Publish Time` to midnight of the report date, when the requested date has a time of day.
* Reserve product binding constraint methods read older reports that have no `Constraint Description` column.
* `get_load_forecast` returns numeric forecast columns instead of `object`.
* Report methods raise `NoDataFoundException` when MISO has no file for the date.
* `MISOAPI` load, generation and forecast methods raise `NoDataFoundException` for a day MISO hasn't published.
* `MISOAPI` LMP methods fill `Location Type` for nodes retired at the end of a quarter, and `MISOAPI.get_pricing_nodes` accepts date strings.
* `MISO.get_binding_constraints_real_time_5_min`, `MISO.get_binding_constraint_overrides_real_time_5_min` and `MISO.get_binding_constraints_real_time_yearly_historical` date the interval ending at midnight at the end of the market day instead of 24 hours early.
* `MISO.get_binding_constraints_real_time_5_min` and `MISO.get_binding_constraint_overrides_real_time_5_min` read a reissued report whose `Hour of  Occurrence` column holds Excel times, such as the one for 2026-01-24, instead of raising `TypeError`.
* Constraint, operating margin, regional fuel mix, mid-term load forecast, LMP and ancillary service price methods raise `NotSupported` for `"latest"`.
* `MISO.get_area_control_error`, `MISO.get_binding_constraints_real_time_intraday` and `MISO.get_interchange_5_min` raise `NotSupported` for a date range.
* `MISO.get_binding_constraint_overrides_real_time_5_min` returns a numeric `Override` column when a day has no overrides.
* `MISO.get_lmp_real_time_5_min_final` and `MISO.get_historical_zonal_load_hourly` raise the HTTP error when a request fails instead of `NoDataFoundException`.
* `MISOAPI` load forecast methods raise `NoDataFoundException` for a day outside the published forecasts.
* `MISOAPI` ancillary service price methods return only the requested range with `use_daily_requests=True`.
* `get_subregional_power_balance_constraints_day_ahead_hourly` and `get_subregional_power_balance_constraints_real_time_5_min` return no rows on a day with no binding constraints, instead of raising `KeyError`.
* `get_reserve_product_binding_constraints_day_ahead_hourly` and `get_reserve_product_binding_constraints_real_time_5_min` return no rows on a day with no binding constraints, instead of one empty row or `KeyError`. The day-ahead method no longer prints the report.
* `get_binding_constraints_supplemental` returns no rows for a report that holds only a blank row and the disclaimer, as on 2027-01-01. It raised `IntCastingNaNError`.

#### NYISO
* `get_interconnection_queue` again returns the developer, zone, status and proposed dates of active projects, whose columns NYISO renamed.
* `get_interconnection_queue` returns a missing value instead of 0 or `TBD` for projects without a capacity, and all capacity columns are numeric.
* `get_interconnection_queue` names the offshore wind, co-located storage, coal, oil and combined turbine fuel codes, and returns `Solid Waste` instead of `=Solid Waste`.
* Methods raise `NoDataFoundException` instead of `BadZipFile` for dates NYISO has no archive for.
* `get_as_prices_day_ahead_hourly` and `get_as_prices_real_time_5_min` work before June 23, 2016, when prices were by region (`East`, `West`, `SENY`).
* Seventeen methods raise `NotSupported` for `"latest"` instead of a date parsing, attribute or type error.
* `get_interconnection_queue` returns `Solar` as the `Generation Type` of projects NYISO lists as `Solar` or `S `.
* `get_generation_outages_forecast` and `get_btm_installed_capacity` end each day at the next local midnight, so `Interval End` is right on the days the clocks change.

#### PJM
* `get_load_forecast_5_min` returns five-minute intervals. `Interval End` was one hour after `Interval Start`.
* `get_regulation_market_monthly` returns 30-minute intervals from October 1, 2025, when PJM moved the regulation market from hourly to half-hourly. `Interval End` was one hour after `Interval Start`, so intervals overlapped.
* Solar and wind forecasts requested with an `end` keep the forecast for the interval that starts at `end`.
* Data Miner requests for a single date return the rows in the last minute of the day, which 15-second feeds such as `get_area_control_error` were missing.
* `get_lmp_real_time_unverified_hourly` returns rows for `locations="hubs"`, `"zones"` or a list of node names.
* `get_emergency_postings` returns the postings made on the day clocks go back when a request ends on it.
* `get_solar_generation_by_area` returns days with no `OTHER` values instead of raising `KeyError`.
* `get_generation_capacity_daily`, `get_cleared_virtuals_daily` and `get_inc_and_dec_bids_day_ahead_hourly` no longer return the interval that starts at `end`.
* `get_marginal_emission_rates_5_min` accepts ranges that cross a year end or PJM's archive date.
* LMP ranges that cross the archive date no longer skip the day clocks go forward when the archive date is the day after it, and ranges that end exactly at the archive date are no longer rejected by Data Miner.
* Node and reserve list methods read `as_of="now"` as the current Eastern time on any machine.
* Data Miner methods raise `NoDataFoundException` when the only row PJM returns starts at `end`, instead of returning an empty DataFrame or raising `KeyError`.
* `get_load_forecast`, `get_load_forecast_historical`, `get_cleared_virtuals_daily`, `get_as_market_results_real_time_hourly` and `get_marginal_emission_rates_5_min` raise `NotSupported` for `"latest"`.
* `get_as_market_results_real_time_hourly` rejects a range that ends after September 1, 2022, when PJM moved the results to five-minute intervals, instead of returning them labelled as hours.
* `get_solar_generation_5_min` returns intervals on the minute. Some started a second or two off the minute, such as 11:00:01 or 04:34:58.955.
* `get_wind_generation_by_area` returns numeric `SOUTH` and `OTHER` columns when PJM has no values for them.
* `get_load_forecast` raises `NotSupported` for a range that does not start today, instead of `ValueError: No objects to concatenate`.
* `get_projected_peak_tie_flow` ends each day at the next local midnight, so `Interval End` is right on the days the clocks change.
* `PJM()` can be created without an API key, so `get_interconnection_queue` and `gridstatus.get_interconnection_queues()` work without one. Methods that read `api.pjm.com` raise the same `ValueError` without a key.

#### SPP
* `get_lmp_real_time_5_min_by_bus` takes `use_daily_files=True` to read SPP's daily file, which has the intervals SPP never posts as 5 minute files. The daily bus file was requested under the wrong name and always answered 404.
* `SPP.get_load_forecast_short_term` and `SPP.get_solar_and_wind_forecast_short_term` read the forecasts published from 01:00 to 01:55 on the day daylight saving time starts. SPP files them in folder `03`, and the methods looked in `02`.
* `get_interchange_real_time` and `get_west_interchange_real_time` return only the requested range for historical dates, no longer miss the last day of each month or March 1 to 24, 2026, and drop the rows that SPP's monthly files repeat.
* `get_ver_curtailments` and `get_ver_curtailments_annual` return missing values instead of zero where SPP reports no curtailment data.
* `get_binding_constraints_real_time_5_min` accepts a tuple of dates, and includes the current day when `end="today"`.
* `get_interconnection_queue` fills `Status` for projects that are terminated, in a facility, special, ICS or DISIS phase two study, or listed as `None`.
* `get_ver_curtailments_annual` and `get_ver_curtailments_by_baa_annual` count each interval once from 2022 on. SPP's yearly files repeat the daily files as monthly files, which doubled the values.
* `get_interchange_real_time` and `get_west_interchange_real_time` return exactly the requested range when it is recent or runs through today.
* `get_solar_and_wind_forecast_by_reserve_zone` works for dates before SPP's western expansion, whose files have no `BAA` column.
* Methods raise `NoDataFoundException` instead of `HTTPError` when SPP has no file for the date.
* `get_capacity_of_generation_on_outage`, `get_ver_curtailments`, `get_ver_curtailments_by_baa`, `get_day_ahead_operating_reserve_prices` and `get_lmp_real_time_5_min_by_location` with daily files raise `NotSupported` for `"latest"`.

#### All ISOs
* Date ranges with no data raise `NoDataFoundException` instead of `ValueError: No objects to concatenate`. A range where every request failed for another reason, such as a timeout, raises the last of those errors instead of the `ValueError`.
* Zip downloads, such as `SPP.get_hourly_load_annual`, raise `NoDataFoundException` when the file does not exist, instead of `BadZipFile`.
* Methods that split requests by hour or by 5 minutes no longer ignore `end` when `date` is `"today"`.
* `"latest"` works together with `error=` and `start=` on date range methods instead of raising `TypeError`.
* `viz.dam_heat_map` labels hours as hour ending, accepts filtered data, and no longer adds a column to the caller's DataFrame.

## v0.38.0 - December 30, 2026

### Documentation & Packaging

* The logo and the Tests badge show on PyPI, and the README's links to repository files work there
* The README's getting-started example, the LMP guide and the example notebooks use current methods and dates the sources still serve
* The EIA examples appear in the documentation's navigation, and executed pages no longer show the library's request log
* Package metadata declares the license as `BSD-3-Clause` and lists Python 3.11 through 3.14

### Breaking Changes

* Drop support for Python 3.10, which reached end of life in October 2026. The releases of Pillow, soupsieve and tornado that fix their known vulnerabilities require Python 3.11.
* Removed `"latest"` support from most methods. They raise `NotSupported`, so pass a date, `"today"` or a range instead. Where `date` defaulted to `"latest"`, as on many `ISONEAPI` and `MISOAPI` methods including `MISOAPI.get_pricing_nodes`, it is now required. `"latest"` remains on methods that only return the current state, such as `get_status`, `Ercot.get_system_as_capacity_monitor`, `MISO.get_area_control_error` and `MISO.get_binding_constraints_real_time_intraday`, and on these:
  * `AESO`: `get_unit_status`, `get_wind_10_min`, `get_solar_10_min`, `get_wind_hourly`, `get_solar_hourly`, `get_wind_forecast_12_hour`, `get_solar_forecast_12_hour`, `get_wind_forecast_7_day`, `get_solar_forecast_7_day`
  * `Ercot`: `get_fuel_mix`, `get_fuel_mix_detailed`, `get_load_forecast`, `get_capacity_committed`, `get_capacity_forecast`, `get_available_seasonal_capacity_forecast`
  * `IESO`: `get_outage_transmission_limits`
  * `ISONEAPI`: `get_load_forecast_by_zone_5_min`, `get_zonal_load_estimated_5_min`, `get_binding_constraints_preliminary_real_time_15_min`
  * `MISO`: `get_lmp_real_time_5_min`, `get_interchange_5_min`
  * `NYISO`: `get_lmp_real_time_5_min`, `get_generation_outages_forecast`
  * `SPP`: `get_fuel_mix`, `get_fuel_mix_by_baa`, `get_fuel_mix_detailed`, `get_fuel_mix_by_baa_detailed`, `get_lmp_real_time_5_min_by_location`, `get_lmp_real_time_5_min_by_bus`, `get_as_prices_real_time_5_min`, `get_operating_reserves`, `get_binding_constraints_real_time_5_min`

### Additions (New Features/Datasets)

#### EPA
* Hourly CAMPD emissions and generation via `EPA.get_clean_air_markets_program_data` in [#917](https://github.com/gridstatus/gridstatus/pull/917)
* Bulk downloads of CAMPD history via `EPA.get_clean_air_markets_program_data_bulk` in [#1007](https://github.com/gridstatus/gridstatus/pull/1007)

#### ERCOT
* `get_60_day_dam_disclosure` and `get_60_day_sced_disclosure` process a disclosure much faster, with the same output: the DAM AS offer curves (about 220 s to 1 s per day) and the curve strings with `output_format=CurveOutputFormat.PG_ARRAY_AS_STRING` are built from whole-frame operations instead of row by row.
* Add `Ercot.get_dc_tie_flow_real_time_5_min` for East, Laredo, North, and Railroad DC tie flows on ERCOT's live dashboard. Negative MW indicate imports into ERCOT. Each row reports an observation at the dashboard timestamp in Central time. [#1025](https://github.com/gridstatus/gridstatus/pull/1025)
* Add `Ercot.get_load_forecast_by_weather_zone_5_min` and `ErcotAPI.get_load_forecast_by_weather_zone_5_min` for the Intra-Hour Load Forecast by Weather Zone (NP3-562-CD): five-minute forecasts for the next two hours from the E and A6 models, published every five minutes. `Ercot` reads the last 7 days from MIS, and `ErcotAPI` reads the archive, which starts on March 26, 2026. [#1036](https://github.com/gridstatus/gridstatus/pull/1036)
* `ErcotAPI.get_historical_data` takes `bulk_download_limit` for archives that serve fewer documents per bulk download request than the batch size. [#1036](https://github.com/gridstatus/gridstatus/pull/1036)
* `get_load_forecast_by_weather_zone_5_min` drops an interval that a forecast lists more than once with different values instead of returning duplicate rows. ERCOT split the last interval's row in two in the forecast posted at 00:27 on May 1, 2026.
* `ErcotAPI` waits as long as a rate limit's `Retry-After` header asks, up to 60 seconds, instead of retrying after 0.2, 0.4 and 0.8 seconds and failing.
* `ErcotAPI.get_historical_data` skips an archive document that ERCOT can't serve instead of failing the whole bulk download, which ERCOT rejects with a 400 when it contains one.

#### CAISO
* Add `CAISO.get_pricing_nodes` and `CAISO.get_aggregated_pricing_nodes` for pricing nodes effective during a requested date range.
* `get_price_corrections` returns `Interval Start` and `Interval End` for each corrected interval, from `Trade Date`, `Hour Ending`, `Interval` and the market's interval length (DAM and RUC 60 minutes, HASP and RTPD 15 minutes, RTD 5 minutes). Hour endings follow OASIS wall-clock numbering: when DST ends, the repeated 1am hour is hour ending 25, and when DST starts, hour ending 3 is skipped.

#### MISO
* Add `MISO.get_lmp_day_ahead_hourly_ex_ante` and `MISO.get_lmp_day_ahead_hourly_ex_post`, which read day-ahead LMPs from MISO's public daily market report files (`YYYYMMDD_da_exante_lmp.csv` and `YYYYMMDD_da_expost_lmp.csv`) and need no API key. They return the same columns, types, `Market` and `Location Type` values, and row order as the `MISOAPI` methods of the same name, with `Energy` computed as `LMP` minus `Congestion` minus `Loss`. A single date returns the whole market day, a date range returns the hours from `date` up to `end`, and a market day whose file MISO does not serve raises `NoDataFoundException`.

#### NYISO
* Add the current transmission outage schedule (`get_transmission_outage_schedules`) and dated day-ahead scheduled, real-time scheduled, and real-time actual outage reports (`get_transmission_outages_day_ahead_scheduled`, `get_transmission_outages_real_time_scheduled`, and `get_transmission_outages_real_time_actual`).
* `NYISO.get_fuel_mix` returns a `Solar` column, which NYISO has reported since November 23, 2026. The fuel mix is now read from oasis-postings, whose files match mis.nyiso.com's for every day and add solar, which mis.nyiso.com leaves out. `Solar` is empty before November 23, 2026, where oasis-postings reports zeros. oasis-postings calls `Other Fossil Fuels` "Oil" and `Other Renewables` "Other" from November 20, 2026, and these keep their existing names.

#### PJM
* Add `PJM.get_as_market_results_real_time_5_min` for five-minute real-time ancillary service market results from December 1, 2026, including Regulation Up and Regulation Down quantities and clearing prices. Earlier results remain available through `PJM.get_real_time_as_market_results`. [#1020](https://github.com/gridstatus/gridstatus/pull/1020)
* Add `PJM.get_regulation_prices_real_time_5_min` for the separate Regulation Up and Regulation Down quantities, requirements, and clearing prices PJM began publishing December 1, 2026. Historical requests to `PJM.get_regulation_prices_5_min` can end at midnight ET on December 1 (exclusive). [#1019](https://github.com/gridstatus/gridstatus/pull/1019)

### Fixes

#### AESO
* Transmission outage reports can be read back to the earliest one. The search stopped after 100 publications, about a year.
* Price methods raise `NoDataFoundException` instead of `KeyError` when there is no data.
* `get_daily_average_pool_price` returns `Daily On Peak Average` as a number (`NaN`) for today before 8 AM, when no on-peak hour is over. The whole column held `None` objects.

#### CAISO
* `get_curtailment`, `get_caiso_renewables_report` and the nine daily energy storage methods (`get_storage_awards_fmm`, `get_storage_awards_ifm`, `get_storage_awards_rtd`, `get_storage_energy_awards_ruc`, `get_storage_energy_bids_fmm`, `get_storage_energy_bids_ifm`, `get_storage_soc_fmm`, `get_storage_soc_hourly`, `get_storage_soc_rtd`) place values on the right hour on DST change days. CAISO's daily reports always hold a 24-hour wall clock (288 five-minute values), but the values were laid out as consecutive intervals from midnight. On a DST end day every value after 1 AM was stamped one hour early and the last hour of the day was missing; on a DST start day every value after 2 AM was stamped one hour late and the last hour spilled into the next day. The report's single 1 AM hour on a DST end day is placed in the first (daylight time) hour, and the 2 AM slots of a DST start day, which CAISO leaves empty, are dropped.
* `get_price_corrections` reads `Report Generated` as UTC, which is what OASIS reports. It was localized as Pacific, so every correction appeared 7 or 8 hours later than it was issued: CAISO's October 20, 2026 day-ahead repricing, posted at 10:43 PST on November 3, showed as 18:43 PST.
* `get_price_corrections` drops rows that OASIS repeats with a blank `Correction Reason`, keeping the row with the reason. On October 6, 2026, two RTD Interval Replacement corrections each appeared twice.
* `get_price_corrections` handles a correction with several reasons. OASIS separates them with an unquoted newline, so the second reason was read as a new row whose `Trade Date` failed to parse. Since October 23, 2026, every range that included trade date October 13, 2026 raised `ValueError`. The reasons are now joined with `; ` in `Correction Reason`.
* `get_price_corrections` logs why each failed attempt failed: the HTTP status, or the OASIS error code and description, such as `1015` while OASIS is still building the summary. Failed attempts were retried without a log, so a trade date that returned nothing gave no reason.
* Daily energy storage methods raise `NotSupported` for `"latest"` instead of a date parsing error.
* `get_curtailment_legacy` no longer logs a `CropBox missing from /Page` warning for every page of every report.
* OASIS methods asked for a single date cover the whole local day on the days the clocks change. They requested 24 hours from midnight, so November 1, 2026, a 25 hour day, came back without its last hour, and March 8, 2026, a 23 hour day, came back with the first hour of March 9. [#1017](https://github.com/gridstatus/gridstatus/pull/1017)
* `get_lmp_day_ahead_hourly` returns older days, with `GHG` missing, instead of failing with `KeyError: "['GHG'] not in index"`. OASIS leaves the GHG component out of the day-ahead all-node file for those days.
* `get_load`, `get_fuel_mix` and `get_storage` keep the newest interval between midnight and 1 AM Pacific, which was always dropped. Just after midnight, `get_load("today")` could return the whole previous day's load labeled as today, because the previous day's file ends with a midnight row.
* `get_seven_day_resource_adequacy_outlook("today")` raises `NoDataFoundException` while CAISO still serves the previous day's file, instead of giving it today's `Publish Time`.

#### EIA
* Keep the crack spread separate from low-sulfur diesel prices in `get_daily_spots_and_futures` and include the Los Angeles diesel price.
* Preserve missing hourly fuel values as NaN when EIA supplies only nulls for a fuel. Reported zeros remain zero.
* `get_daily_spots_and_futures` returns NaN when EIA lists a petroleum price change as `NA`. Previously, one missing change could prevent the entire report from loading.
* `get_dataset` returns `MW` as floats for `electricity/rto/interchange-data` and `electricity/rto/region-sub-ba-data`. The EIA API sends values as strings, and these two datasets passed them through, so `df["MW"].sum()` joined the strings (`'-433-96'`) instead of adding them.

#### ERCOT
* `ErcotAPI.get_historical_data` raises `NoDataFoundException` instead of `ValueError` when the archive can't serve any of the documents.
* `ErcotAPI` retries requests that ERCOT answers with a server error (HTTP 5xx), as it does for rate limits, instead of failing or leaving those days out of a date range.
* 60-day DAM disclosures from before ERCOT split RRS into RRSPFR, RRSFFR and RRSUFR return the single RRS product as `RRS Offer Curve` in the generation resource, load resource and ESR AS offers and `RRS Awarded` in the generation and load resource data. Their `PRICE RRS` and `RRS Awarded` columns were dropped.
* `ErcotAPI.get_60_day_dam_disclosure` skips archive documents that repost only some of the disclosure files, such as the supplementals posted 2015-03-03 and 2017-05-23, instead of failing with "Missing files" for operating days 2015-01-02 and 2017-03-24.
* `get_60_day_dam_disclosure` places each hour of the fall-back day, which ERCOT numbers 1 to 25, at its own interval. Hours ending 3 to 25 were an hour late: the second 1 AM hour was missing and hour ending 25 was placed at midnight of the next day, on top of that day's first hour.
* 60-day DAM generation resource, load resource and ESR AS offer curves have a null price, not $0, for blocks where the service has no price. A block's MW quantity is shared by every service offered in the row, and a blank price means that service was not offered at the block. Each curve keeps one pair per block, so position i is block i in every service's curve from the row. For TURQBESS_ESR1 on September 22, 2026 hour ending 11, the RRSPFR curve was `[[0, 48], [0.1, 99.7], [0.1, 38.3]]` and is now `[[null, 48], [0.1, 99.7], [0.1, 38.3]]`.
* `get_as_reports_sced` and `ErcotAPI.get_as_reports_sced` return DST end days. The report's `Repeated Hour Flag` column was ignored, so the report for November 1, 2026 raised `AmbiguousTimeError`. Runs flagged `N` in the 1 AM hour are now placed in daylight time and runs flagged `Y` in standard time, and runs from the two hours that share a wall-clock timestamp keep separate offer curves.
* `get_highest_price_as_offer_selected_sced` places 1 AM SCED runs on fall-back days with the `Repeated Hour Flag` from the 2-day SCED AS reports, which cover the same runs. A timestamp that occurs in only one of the two 1 AM hours is kept; a timestamp shared by a run in each hour is still omitted with a warning, because the source merges their rows. For November 1, 2026 this returns 16 of the 24 runs in the two hours instead of none.
* `get_highest_price_as_offer_selected_sced` returns the unambiguous rows on fall-back days instead of failing the entire report. It warns and omits both 1 AM hours because the source sorts their rows together without a UTC offset or repeated-hour flag. These hours remain missing; their timestamps are not guessed.
* `get_temperature_forecast_by_weather_zone` handles every DST end day, not only November 2, 2025. ERCOT labels the repeated hour on November 1, 2026 the same way, so files covering it returned two rows for 2:00 CST and none for 1:00 CST.
* `get_planned_outage_capacity_7_day` no longer returns duplicate rows for November 1, 2026. ERCOT lists hour ending 1 four times on that day, so the first row for each hour is kept.
* `parse_timestamp_from_friendly_name` reads times in files from the first 1am hour on DST end days as daylight time. Only file names with `xhr` are from the repeated hour, but every 1am file was read as standard time, so methods that filter documents by file-name time, such as `get_lmp_by_settlement_point`, `get_lmp_by_bus`, `get_sced_system_lambda` and `get_spp`, did not return a first-hour file until an hour after it posted.
* `ErcotAPI.get_shadow_prices_sced`, `get_lmp_by_settlement_point` and `get_lmp_by_bus` place SCED runs from the first 1am hour on DST end days in daylight time. The public API returns `RepeatedHourFlag` as a boolean rather than `Y`/`N`, so every run from 1:00 to 1:59 was localized to standard time, an hour late, and runs from both hours could share a timestamp.
* `get_indicative_lmp_by_settlement_point`, `ErcotAPI.get_indicative_lmp_by_settlement_point` and `get_indicative_mcpc_rtd` place the interval that ends at the change from daylight to standard time on DST end days. ERCOT labels both boundaries of the repeated hour `02:00` and tells them apart with the interval's repeated-hour flag, which was ignored because pandas reads 02:00 as unambiguous. On November 1, 2026 the 1:55 CDT run returned two intervals starting at 1:55 CST, with different prices, and none at 1:55 CDT. `get_indicative_mcpc_rtd` also drops rows that appear unchanged in more than one file.
* `get_hourly_load_post_settlements` returns only the requested dates. It ignored `end` and returned every hour of the year `date` falls in, so a request for July 2023 returned all of 2023. Intervals starting from `date` up to `end` are returned, and a range spanning several years downloads each year's file. With no `end`, it still returns the whole year.
* Methods that read many MIS documents reuse one connection, about 10 times faster on 20 small files, and send a request again when ERCOT drops the connection. A failed download in these methods raises `requests.HTTPError` instead of `urllib.error.HTTPError`.
* Disclosure curves with the default list output are built from whole arrays, about 6 times faster with the same output.
* `ErcotAPI` never waits less than its backoff delay when rate limited, retries rate-limited AS report downloads, and reports the HTTP status when it can't get a token.
* `ErcotAPI.get_system_load_charging_4_seconds` drops the duplicate rows ERCOT publishes when DST ends.
* `get_fuel_mix` and `get_fuel_mix_detailed` raise `NoDataFoundException` for a date with no readings instead of returning an empty frame.
* `ErcotAPI.get_lmp_by_settlement_point` raises `NoDataFoundException` when ERCOT returns no rows.
* `ErcotAPI` bulk downloads wait up to 90 seconds for ERCOT to start sending, which takes over 20 seconds for hundreds of documents.
* `get_as_monitor` and `get_real_time_adders_and_reserves` raise `NotSupported` and name the method that replaces them, `get_system_as_capacity_monitor` and `get_real_time_adders`. ERCOT removed the page the first one read, and the reserves the second one returned ended when real-time co-optimization started on December 5, 2025.

#### IESO
* Requests to `www.ieso.ca` (`get_forecast_surplus_baseload_generation`) verify against certifi's roots plus the bundled DigiCert Global G2 TLS RSA SHA256 2020 CA1 intermediate, instead of a bundled chain that replaced certifi. The intermediate still covers the server leaving it out of its chain, and a move to another root that certifi trusts no longer breaks these requests.
* Requests are tried up to 3 times when IESO drops the connection.
* `get_forecast_surplus_baseload_generation` raises `NoDataFoundException` for a day IESO skipped, such as December 14, 2026, instead of an XML parsing error.
* `get_load_zonal_5_min` and `get_load_zonal_hourly` raise `NoDataFoundException` instead of `ValueError` when IESO serves none of the years in the range. A year IESO doesn't serve is still left out of the result. IESO serves the 5-minute file only for the current year.

#### ISONE
* `ISONEAPI.get_lmp_real_time_5_min_prelim` and `get_lmp_real_time_5_min_final` return both 1 AM hours on the DST end day. The API serves the daylight-time 1 AM hour under `starthour/00` and the standard-time one under `starthour/01`, so a request for the daylight-time hour returned the standard-time hour instead, and a range covering both hours returned the standard-time hour twice. On November 1, 2026, real-time runs that started after 1:00 EDT never received 1:05 to 1:55 EDT. Each request now returns only its own hour.
* `ISONEAPI` errors give the HTTP status and leave out the query parameters.
* Days without data raise `NoDataFoundException`.
* `Publish Time` of `get_solar_forecast` and `get_wind_forecast` is 10:00 on the days the clocks change, instead of 9:00 or 11:00.
* `get_fuel_mix`, `get_load` and the LMP methods localize the repeated 1 AM hour when the data has only one of the two hours.
* `ISONEAPI` day-ahead ancillary service strike prices no longer fail when ISO-NE leaves out the closeout charge override.

#### MISO
* `MISOAPI` requests now time out (10 seconds to connect, 75 seconds without a response) and raise `requests.Timeout`. They previously had no timeout, so a connection the API stopped answering could block a call indefinitely.
* `MISOAPI` requests verify again. On October 22, 2026, MISO moved `apim.misoenergy.org` to a certificate issued by GlobalSign GCC R46 OV TLS CA 2025 (GlobalSign Root R46). `MISOAPI` verified against a bundled certificate chain instead of certifi, and that chain didn't include the new root, so every request failed with `SSLCertVerificationError`. Requests now verify against certifi's roots plus the bundled GlobalSign GCC R46 OV TLS CA 2025 intermediate, so a later move to another root that certifi trusts doesn't break them.
* `get_solar_forecast` and `get_wind_forecast` raise the real HTTP error when MISO's daily `_mom.xlsx` report fails with a status other than 404, such as 503. Those errors were swallowed, so the call raised `UnboundLocalError` instead. The report is now downloaded with `requests`, like NYISO's downloads, so machines whose certificate store lacks MISO's root no longer fail with `SSLCertVerificationError`. A 404 still raises `NoDataFoundException`.
* `get_fuel_mix` for yesterday returns only yesterday.
* `MISOAPI` waits as long as a rate limit's `Retry-After` header asks.
* `MISOAPI` retries dropped connections and requests MISO stops answering, up to `max_retries` times and at most twice for timeouts. They were raised at once, and in a date range the days they hit went missing.
* Final five-minute LMP files are read about 10 times faster.
* Yesterday's fuel mix and 5-minute LMPs no longer return the day before just after midnight.
* Missing load forecast and look-ahead files raise `NoDataFoundException` instead of `HTTPError`.
* `MISO.get_load` raises `NoDataFoundException` instead of `KeyError` just after midnight Eastern Standard Time, while MISO has no interval for the new day yet.
* `MISOAPI.get_interchange_hourly` raises `NoDataFoundException` for a day MISO hasn't published. MISO publishes a day's interchange the next morning.

#### NYISO
* `NYISO.get_interconnection_queue` returns real withdrawn projects. The `Withdrawn` sheet's blank padding rows, which have only `State` filled in, were returned as about 1,060 empty Withdrawn projects, and a title row added above the `Cluster Projects-Withdrawn` header made all of its 312 projects come back with empty values. Blank rows are now dropped and the header row is found by its `Queue Pos.` cell, so on November 26, 2026 the queue held 2,148 projects instead of 3,215, and `Interconnection Location` was missing for 11 of them instead of 1,386.
* `NYISO.get_interconnection_queue` fills `Last Updated Date` for withdrawn projects from the sheets' `Last Update` column. It was always empty for them, and the date only appeared as `Withdrawn Date`.
* `NYISO.get_interconnection_queue` returns a project only once when NYISO lists it on both an active sheet and a withdrawn sheet, keeping the withdrawn row. On November 26, 2026, three cluster projects (C26-0032, C26-0047 and C26-0048) appeared as both Active and Withdrawn. Projects are matched on queue position and name, so separate phases that share a queue position, such as 0031 and 0127A, are still returned separately.
* Real-time files posted during the DST end day's repeated 1 AM hour parse. Files without a `Time Zone` column were localized by inferring the hour from the repeated times, which a file posted during that hour doesn't have yet, so on November 1, 2026 `get_lmp_real_time_5_min`, `get_lmp_real_time_15_min`, `get_interface_limits_and_flows_5_min`, and `get_lake_erie_circulation_real_time` raised `AmbiguousTimeError` or returned no rows for one to two hours. A daily file without the repeat now reads the 1 AM times as daylight time, which NYISO posts first, and a latest-interval file reads them as whichever 1 AM hour is closest to the file's `Last-Modified` time.
* `NYISO.get_limiting_constraints_real_time` now reads NYISO's `Time Stamp` as the end of the interval instead of the start, so every interval was previously reported 5 minutes late. Real-time limiting constraints use the same convention as real-time LBMPs: from July to September 2026, when a single constraint bound for one isolated interval, zonal congestion appeared in the LBMP with the same timestamp in 108 of 109 cases. Each daily file holds the stamps 00:00 through 23:55, so a single day's intervals now end between 00:00 and 23:55.
* `NYISO.get_generators` downloads the Gold Book generator workbook with `requests` instead of `pd.read_excel(url)`. The read went through urllib, whose default certificate store often lacks the root that nyiso.com chains to, so it raised `SSLCertVerificationError: unable to get local issuer certificate`.
* Capacity price and generator downloads raise an error with the HTTP status when NYISO doesn't return the file.

#### PJM
* LMP methods build `Location Name` and `Location Short Name` from the LMP feed instead of PJM's pnode directory, which lags PJM's model. On December 16, 2026 PJM priced 118 new nodes, 116 of which the directory didn't list, so those rows had no `Location Name`. The day-ahead and verified real-time feeds send the short name, voltage and equipment: the full name is the short name and the voltage, each padded to 8 characters, then the equipment, or the short name alone for a node without equipment or with a name longer than 8 characters. The unverified real-time and IT SCED feeds send the full name, and the short name is its first 8 characters when a voltage and equipment follow. Full names match the directory's for every node in the first day-ahead hour of eight days from 2008 to 2026, except node 5022438 in 2008 and 2011, which the feed calls `HARRISON` and the directory `HARRISONTAP`. A few nodes whose short name was an empty string, such as WALLENPAUPACK and OVEC, now have one. LMP methods no longer download the pnode directory, which took about 19 seconds per call.
* Data Miner queries return the rows before an `end` that falls within a minute. Data Miner filters to the minute and rows in the minute of `end` were dropped, so a window ending at 12:02:40 returned nothing after 12:01:59, which held back every 15-second feed (`get_area_control_error`, `get_instantaneous_dispatch_rates`, `get_operational_reserves`, `get_wind_generation_instantaneous`) until the minute ended. It also held back 5-minute feeds whose rows post within the minute they are stamped (`get_load`, `get_solar_generation_5_min`, `get_tie_flows_5_min`, `get_transfer_interface_information_5_min`) until the next posting.
* Data Miner queries for a window ending about now draw a random page size, since Data Miner answers an identical query from its cache for 20 seconds and would hide rows posted since.
* Data Miner requests with a start and end now filter on the feed's UTC timestamp instead of its EPT timestamp. Data Miner reads an EPT time in the repeated 1 AM hour as standard time, so on November 1, 2026 a request starting at 1:00 EDT (05:00 UTC) returned the 1:00 EST hour (06:00 UTC) instead. Feeds whose date filter only exists in EPT (`generated_at`, `forecast_execution_date`) still filter in EPT. Rows at the exclusive `end` are now dropped by UTC time, so the other copy of a repeated hour is kept.
* Ranges ending on December 31 Eastern no longer fail on archived feeds, which reject the UTC range because it spans two years.
* A query made just after a feed updates no longer fails when PJM's `totalRows` is behind the rows it returned.

#### SPP
* `get_as_prices_real_time_5_min(use_daily_files=True)` now combines mileage and service prices within each interval and balancing area. Previously, daily files returned zero mileage for numbered zones and zero service prices for balancing areas.
* `get_fuel_mix` and `get_fuel_mix_detailed` only return intervals that both the SPP and SWPW BAAs report. Each BAA's rolling 2-hour file holds 24 intervals, so when one file was an interval ahead, the oldest interval of the other came back as a single-BAA total, for example West-only wind of 132.6 MW instead of 15,139.1 MW. Intervals before SWPW joined on April 1, 2026 still come from SPP alone. The summing logic is now available as `gridstatus.spp.combine_baa_fuel_mix`.
* `get_binding_constraints_real_time_5_min` and single-date `get_fuel_mix` requests end a day at the next local midnight. They added 24 hours to midnight, so November 1, 2026, a 25 hour day, ended at 23:00 CST: a real-time binding constraints range crossing midnight that night skipped the intervals from 23:00 CST (after its first interval, when it started after 23:00).
* The short-term and mid-term load and solar and wind forecast methods, `get_solar_and_wind_forecast_by_reserve_zone`, `get_load_forecast`, `get_load_forecast_by_baa`, `get_load`, and `get_load_by_baa` read the right file for each 1am hour when DST ends, every year, not only November 2, 2025. On November 1, 2026 SPP posted the first 1am hour's 5-minute files without a suffix and the second hour's with a "d" (`0100d` through `0155d`), and named the hourly file published in the second 1am hour `0200` and the 2am one `0200d`. Both 1am hours read the same file, so ranges returned duplicate rows and missed the second hour. `Publish Time` now comes from the requested time instead of the file name.
* `get_interchange_real_time` returns historical data again. The cutoff for SPP's March 2026 file rename (`TieFlows_SPP_` prefix) was a timezone-naive timestamp compared with the timezone-aware start date, so every date more than two days old, such as `get_interchange_real_time("2025-01-01")`, raised `TypeError: Cannot compare tz-naive and tz-aware timestamps`, and date ranges raised `ValueError: No objects to concatenate`. The cutoff is now in Central time, and the start of a date range goes through the same date handling as a single date.
* `get_west_interchange_real_time` reads SWPW historical files from April 2026 on. Since `TieFlows_SWPW_Apr2026.csv`, SPP names the time column `#GMTTIME` instead of `GMTTIME`, so `get_west_interchange_real_time("2026-04-01")` raised `KeyError: 'GMTTime'` and a March to May 2026 range returned only March. A leading `#` is now stripped from column names in both interchange methods.
* `get_interchange_real_time` and `get_west_interchange_real_time` retry a download that SPP interrupts, or cuts off in the middle of a line, while it rewrites the file.

#### All ISOs
* Date ranges that are split into chunks of whole days keep every chunk at the range's local time of day across a clock change. Each day was counted as 24 hours, so after the spring change the chunks started at 01:00, and sources that only accept whole days rejected them. A request for one CAISO node's day-ahead prices from January to July 2024 returned 49 of April's 720 hours and none of May's. This affects the CAISO OASIS methods that request 31 days at a time (`get_oasis_dataset`, the load forecasts, `get_load_hourly`, `get_gas_prices`, `get_ghg_allowance`, `get_as_procurement`, `get_nomogram_branch_shadow_prices_day_ahead_hourly` and LMPs for named locations), `AESO.get_generator_outages_hourly`, and the PJM methods that request 30 or 365 days at a time.
* `viz.load_over_time` works with load data that has `Interval Start` and `Interval End` columns instead of raising `ValueError`.
* Methods that split requests by hour or 5 minutes return the whole day for `"today"` on DST days. The range was 24 hours, so it stopped at 23:00 on the 25 hour fall-back day and ran into the next day on the 23 hour spring-forward day.

## v0.37.0 - October 22, 2026

### Documentation & Packaging

* Clarified when to use the open source `gridstatus` library versus the hosted Grid Status API and `gridstatusio` client
* Streamlined the installation and getting-started documentation
* Improved PyPI metadata with a clearer description, expanded keywords and classifiers, and additional project URLs

### Breaking Changes

* Removed the `save_to` parameter from data retrieval methods. Data is no longer written to CSV files as it is fetched; callers should save the returned DataFrame themselves (e.g. with `df.to_csv(...)`). The `load_folder` utility remains available for loading previously saved CSV folders.
* Removed `MISOAPI.get_medium_term_load_forecast_hourly`. Use `get_load_forecast_mid_term_by_region` instead, which fetches the mid-term load forecast by publish date across the full horizon. Use `max_offset=1` to fetch only the first forecast day after the publish date. in [#892](https://github.com/gridstatus/gridstatus/pull/892)
* Removed the PJM FTR methods `PJM.get_ftr_option_paths_monthly`, `PJM.get_ftr_source_sink_monthly_prompt`, and `PJM.get_ftr_source_sink_monthly_non_prompt` in [#881](https://github.com/gridstatus/gridstatus/pull/881)
* Removed `"latest"` support from most ERCOT methods. It remains on the fuel mix, load forecast, and capacity forecast methods and on latest-only methods such as `Ercot.get_status` in [#891](https://github.com/gridstatus/gridstatus/pull/891)
* Renamed `Ercot.get_3_day_highest_price_sced` to `Ercot.get_3_day_highest_price_bids_selected_sced` to distinguish it from the new offers dataset in [#860](https://github.com/gridstatus/gridstatus/pull/860)

### Deprecations

* `get_lmp` on CAISO, ERCOT, MISO, PJM, NYISO, and ISONE now emits a `DeprecationWarning`. Use the per-dataset methods instead, which take only `date`, `end`, and `verbose` and return all locations, such as `CAISO.get_lmp_day_ahead_hourly`, `Ercot.get_lmp_by_settlement_point`, `MISO.get_lmp_real_time_5_min`, `PJM.get_lmp_real_time_hourly`, `NYISO.get_lmp_real_time_15_min`, and `ISONE.get_lmp_day_ahead_hourly`, in [#890](https://github.com/gridstatus/gridstatus/pull/890)

### Additions (New Features/Datasets)

#### NYISO
* NYISO Area Control Error (ACE) data available at https://mis.nyiso.com/public/P-38list.htm requested in [#906](https://github.com/gridstatus/gridstatus/issues/906)
* NYISO generation maintenance forecast and hourly zonal load via `NYISO.get_generation_outages_forecast` and `NYISO.get_zonal_load_hourly` in [#889](https://github.com/gridstatus/gridstatus/pull/889)

#### CAISO
* CAISO real-time 15-minute ancillary service prices via `CAISO.get_as_prices_real_time_15_min`
* CAISO EDAM wind and solar forecast via `CAISO.get_edam_wind_solar_forecast` in [#866](https://github.com/gridstatus/gridstatus/pull/866)
* CAISO Imbalance Reserve and Reliability Capacity prices via `CAISO.get_ir_rc_prices` in [#868](https://github.com/gridstatus/gridstatus/pull/868)
* CAISO Imbalance Reserve requirements and Imbalance Reserve and Reliability Capacity awards via `CAISO.get_ir_rc_requirements_awards_dam`, `CAISO.get_ir_rc_requirements_awards_2da`, and `CAISO.get_ir_rc_requirements_awards_3da` in [#887](https://github.com/gridstatus/gridstatus/pull/887)
* CAISO aggregated generation outages by trading hub via `CAISO.get_aggregated_generation_outages` in [#894](https://github.com/gridstatus/gridstatus/pull/894) and [#902](https://github.com/gridstatus/gridstatus/pull/902)
* CAISO price corrections via `CAISO.get_price_corrections` in [#900](https://github.com/gridstatus/gridstatus/pull/900)

#### ISONE
* ISO-NE five-minute total demand via `ISONEAPI.get_total_demand`, including estimated storage charging as `Storage Load`, in [#873](https://github.com/gridstatus/gridstatus/pull/873) and [#878](https://github.com/gridstatus/gridstatus/pull/878)
* ISO-NE marginal fuel type flags via `ISONEAPI.get_marginal_fuel_type` in [#880](https://github.com/gridstatus/gridstatus/pull/880)
* ISO-NE five-minute zonal load forecast via `ISONEAPI.get_load_forecast_by_zone_5_min` in [#889](https://github.com/gridstatus/gridstatus/pull/889)
* ISO-NE morning report via `ISONEAPI.get_morning_report` in [#903](https://github.com/gridstatus/gridstatus/pull/903)
* ISO-NE day-ahead offers and bids via `ISONEAPI.get_ancillary_services_energy_offers_day_ahead`, `ISONEAPI.get_ancillary_services_ard_offers_day_ahead`, `ISONEAPI.get_ancillary_services_drr_offers_day_ahead`, `ISONEAPI.get_drr_offers_day_ahead`, `ISONEAPI.get_ard_bids_day_ahead`, `ISONEAPI.get_import_offers_export_bids_day_ahead`, and `ISONE.get_energy_offers_day_ahead` in [#969](https://github.com/gridstatus/gridstatus/pull/969)

#### SPP
* SPP day-ahead LMP by bus via `SPP.get_lmp_day_ahead_hourly_by_bus` in [#872](https://github.com/gridstatus/gridstatus/pull/872)

#### EIA
* EIA Facility Fuel (EIA-923) dataset in [#912](https://github.com/gridstatus/gridstatus/pull/912)
* `EIA.get_grid_monitor` support for the Black Hills Energy (`BHBA`) and Southwest Power Pool West (`SWPW`) balancing authorities, which EIA began publishing on June 22, 2026

#### PJM
* PJM Emergency Postings now includes `Is Drill` from the XML `pjmDrill` flag
* `PJM.get_emergency_postings` accepts date ranges, read from PJM's public postings endpoint, in [#911](https://github.com/gridstatus/gridstatus/pull/911)

#### ERCOT
* ERCOT `get_interconnection_queue` now recovers GIS columns whose merged multi-row headers previously parsed as unnamed and were dropped: `Financial Security and Notice to Proceed Provided`, `Approval Date for Submission of Proof of Site Control`, `Meets Planning Guide QSA (Section 5.9) Prerequisites`, and `Change Indicators` in [#932](https://github.com/gridstatus/gridstatus/issues/932)
* ERCOT Available Resource Planned Outage Capacity 7 Day and Future datasets in [#884](https://github.com/gridstatus/gridstatus/pull/884), using the NPRR 1287 planned outage limit (POL) columns in [#905](https://github.com/gridstatus/gridstatus/pull/905)
* ERCOT 3-Day Highest Price Offered in SCED via `Ercot.get_3_day_highest_price_offered_sced` in [#860](https://github.com/gridstatus/gridstatus/pull/860)
* ERCOT load by weather zone and forecast zone via `ErcotAPI.get_load_by_weather_zone` and `ErcotAPI.get_load_by_forecast_zone` in [#876](https://github.com/gridstatus/gridstatus/pull/876) and [#877](https://github.com/gridstatus/gridstatus/pull/877)
* `Ercot.get_interconnection_queue` now parses every project sheet in the GIS report, including small generation and inactive projects, in [#810](https://github.com/gridstatus/gridstatus/pull/810)
* ERCOT Load Distribution Factors (NP4-159-CD) via `ErcotAPI.get_load_distribution_factors`, with reports back to December 2016
* ERCOT SCED AS Price Corrections via `Ercot.get_mcpc_sced_price_corrections`
* ERCOT Real Time AS, SCED Shadow Price, and Settlement Only Generator Price Corrections via `Ercot.get_mcpc_spp_real_time_price_corrections`, `Ercot.get_shadow_price_real_time_price_corrections`, and `Ercot.get_sog_price_real_time_price_corrections`
* ERCOT 2-Day Aggregate Gen Summary, Load Summary, and Output Schedule datasets via `Ercot.get_aggregate_gen_summary_2_day`, `Ercot.get_aggregate_load_summary_2_day`, and `Ercot.get_aggregate_output_schedule_2_day`
* ERCOT LMP Price Corrections by settlement point and by electrical bus via `Ercot.get_lmp_by_settlement_point_price_corrections` and `Ercot.get_lmp_by_bus_price_corrections`
* ERCOT price correction getters accept `published_after` to skip documents already ingested
* ERCOT uncapped SCED prices via the new `Uncapped System Lambda`, `Uncapped LMP`, and `Uncapped MCPC` columns on `Ercot.get_sced_system_lambda`, `Ercot.get_lmp_by_bus`, and `Ercot.get_mcpc_sced`. ERCOT began publishing these alongside the capped prices on August 27, 2026 with NPRR1290 and NPRR1323. The two values differ only when the price would exceed the Value of Lost Load. Files published before that date have no uncapped value, so the column is null for earlier data.
* ERCOT uncapped price corrections via the new `Uncapped MCPC Original` and `Uncapped MCPC Corrected` columns on `Ercot.get_mcpc_sced_price_corrections` and the new `Uncapped LMP Original` and `Uncapped LMP Corrected` columns on `Ercot.get_lmp_by_bus_price_corrections`. ERCOT began publishing these on September 1, 2026. Files published before that date have no uncapped values, so the columns are null for earlier data.
* ERCOT `read_doc`, `read_docs`, `_get_document`, and `_get_documents` accept a `session`, so secure MIS reports can be fetched with a `requests.Session` that presents a client certificate, such as one loaded from a password-protected PFX

#### MISO
* MISO Area Control Error dataset via `MISO.get_area_control_error`
* MISO real-time and day-ahead generation fuel mix by region via `MISOAPI.get_generation_fuel_mix_by_region_real_time` and `MISOAPI.get_generation_fuel_mix_by_region_day_ahead` in [#886](https://github.com/gridstatus/gridstatus/pull/886)

### Fixes

#### MISO
* `MISO.get_binding_constraints_supplemental` now tries the `.xlsx` report when the `.xls` URL returns 404, preserving support for both file formats and continuation sheets.
* `MISO.get_binding_constraints_supplemental` reads every worksheet, including headerless continuation sheets, so large reports are no longer cut off at the first sheet in [#963](https://github.com/gridstatus/gridstatus/pull/963)
* `MISO.get_load_forecast` and `MISO.get_zonal_load_hourly` handle the load report layout MISO began publishing on April 27, 2026 in [#865](https://github.com/gridstatus/gridstatus/pull/865)
* MISO real-time five-minute LMP intervals are no longer five minutes late. MISO labels each interval by its end, which was previously read as the start, in [#946](https://github.com/gridstatus/gridstatus/pull/946)

#### NYISO
* `NYISO.get_lmp` with `market=REAL_TIME_15_MIN` no longer mislabels the newest 5-minute RTD interval as 15-minute RTC data when the daily realtime file updates before the latest-interval file. Mislabeled rows produced 15-minute intervals starting off the quarter-hour grid (e.g. 05:25-05:40). 15-minute rows are now required to end on a quarter-hour boundary, and the affected rows stay in the `REAL_TIME_5_MIN` output.
* NYISO methods now read from `oasis-postings.prod.nysdi.com` instead of mis.nyiso.com, except fuel mix. NYISO stopped updating the load forecast and behind-the-meter files on mis.nyiso.com in October 2026, in [#960](https://github.com/gridstatus/gridstatus/pull/960) and [#961](https://github.com/gridstatus/gridstatus/pull/961)

#### PJM
* PJM Data Miner requests no longer write the API subscription key to the log. `PJM._make_api_call` and `ISOBase._get_json` logged each request's keyword arguments, including the `Ocp-Apim-Subscription-Key` header, at INFO level. Header and `auth` values are now logged as `<redacted>`; header names and query parameters are still logged.
* PJM Data Miner queries no longer follow the API's `next` links. Data Miner can keep answering a query it has served before with the result set it computed at the time, page by page, across the feed's later data loads, so a multi-page pull could mix an old result set with the current one and a query with no date filter could stay frozen indefinitely. `_get_pjm_json` now requests each page by explicit `startRow`, draws a random page size for queries without a date filter so no two pulls send the same URLs, re-requests a single-page result with a second size and requires the two copies to match, and raises `DataMinerSnapshotMismatch` after one retry when the pages disagree on `totalRows` or return fewer rows than it reports. Observed on `agg_definitions`, `sync_pri_reserves_buses_list` and `sync_pri_reserves_resources_list` after PJM's 2026-09-15 bus model update.
* PJM LMP methods no longer drop prices for pnodes PJM has since retired. The pnode directory used to be fetched with an active-only filter and inner-merged onto the prices, so any node retired after a delivery date lost its entire history from that date's results whenever the data was fetched again. Fetching one historical day-ahead hour now returns 13,018 nodes where it previously returned 11,681. `PJM.get_pnode_ids` takes a new `include_terminated` argument for the same reason, defaulting to `False` so its existing output is unchanged.
* `PJM.get_emergency_postings` with a date range now returns postings made on the day of `end`. The public REST endpoint leaves out postings made on its `stop` date, so a range ending today returned nothing posted today until the next day.
* PJM real-time five-minute LMP requests make fewer Data Miner queries in [#882](https://github.com/gridstatus/gridstatus/pull/882)
* `PJM.get_gen_outages_by_type` sets `Publish Time` to 06:00 Eastern on the forecast execution date instead of midnight in [#949](https://github.com/gridstatus/gridstatus/pull/949)

#### CAISO
* `CAISO.get_curtailment` no longer raises `AmbiguousTimeError: Cannot infer dst time from 2026-11-01 01:00:00` for reports from October 1, 2026 onward. The daily renewables report's daily and monthly charts were timestamped by stepping from midnight in UTC, which left every point past a daylight saving change an hour off local midnight, so October's monthly point ended at the repeated 1 AM hour on November 1. They now start at local midnight. The curtailment data itself is hourly and unaffected.
* `CAISO.get_curtailment` no longer raises `Renewables report column curt_monthly_ytd_perc_mwh returned 12 values ... expected 13` for some reports published on the last day of a month, such as June 30, 2025. On those days the report's rolling monthly curtailment percentage chart covers the 12 months ending with the current month instead of 13, so its oldest month is now returned as null.
* CAISO OASIS requests use HTTPS in [#855](https://github.com/gridstatus/gridstatus/pull/855)
* CAISO day-ahead LMP now includes the GHG component, which was previously always 0, in [#867](https://github.com/gridstatus/gridstatus/pull/867)
* CAISO historical outlook CSVs no longer fail SSL verification on systems missing the Sectigo Root R46 certificate in [#943](https://github.com/gridstatus/gridstatus/pull/943)

#### ERCOT
* `Ercot.get_fuel_mix_detailed` no longer raises `AttributeError: 'float' object has no attribute 'get'` when Ercot reports one interval under two timestamps a few seconds apart and splits the fuel types between them. The fuel types missing from each timestamp are now returned as null instead of failing the whole request, matching the behavior `Ercot.get_fuel_mix` already had.
* `Ercot.get_fuel_mix_detailed` no longer raises `KeyError: 'Power Storage Charging'`. Ercot's fuel mix dashboard now reports `Power Storage Charging` and `Power Storage Discharging` alongside `Power Storage` in every interval, with no monthly capacity for either. The returned columns are unchanged.
* `Ercot.get_fuel_mix` and `Ercot.get_fuel_mix_detailed` now sort by `Time`. Ercot publishes the two halves of a split interval out of chronological order, which previously produced an unsorted `Time` column.
* `Ercot.get_hourly_load_post_settlements` no longer raises `BadZipFile: Bad CRC-32` on zip archives whose central directory disagrees with the local file header, as published for the 2026 Native_Load archive. Reading now falls back to the local file header's CRC and sizes, which are still validated against the data.
* `Ercot.get_sced_system_lambda`, `Ercot.get_lmp_by_bus`, and `Ercot.get_mcpc_sced` no longer raise `KeyError` on files published from August 27, 2026 onward. ERCOT renamed the price column in each of these reports to `CappedSystemLambda`, `CappedLMP`, and `CappedMCPC` when NPRR1290 and NPRR1323 were implemented. The capped value is the same series these methods have always returned, so it keeps its existing column name and no output changes meaning. Older files that use the original names still parse.
* `Ercot.get_mcpc_sced_price_corrections` and `Ercot.get_lmp_by_bus_price_corrections` no longer fail on files published from September 1, 2026 onward, when ERCOT renamed the original and corrected price columns with a `Capped` prefix, and, in the bus report, renamed `ElectricBusName` to `ElectricalBus` and `DSTFlag` to `RepeatedHourFlag`. The capped values keep their existing column names. Each file is normalized before concatenation, so a fetch that spans the cutover no longer raises `Buffer has wrong number of dimensions` from the duplicated flag column.
* `Ercot.get_60_day_sced_disclosure` no longer raises `ValueError: Unknown curve type found` on Resource AS Offers files starting with Operating Day June 25, 2026. These files carry an explicit `Offer Type` column (`ONRES`/`OFFNS`/`REGDN`), which is now mapped directly to the curve type instead of inferring it from which price columns hold values. The explicit column is also required to classify the ECRS-only rows these files contain under both `ONRES` and `OFFNS`. Padding rows holding no price or quantity values are dropped to keep the output consistent with earlier files.
* `Ercot.get_60_day_sced_disclosure` uses ERCOT's April 10, 2026 supplemental Resource AS Offers file for data dates from December 5, 2025 to February 2, 2026, which corrects the data in the regular disclosures, in [#863](https://github.com/gridstatus/gridstatus/pull/863)
* `Ercot.get_60_day_sced_disclosure` handles the Resource AS Offers column renames from late March 2026, which previously labeled every offer as `Online`, in [#885](https://github.com/gridstatus/gridstatus/pull/885)

#### SPP

* `SPP.get_load_by_baa_hourly` returns the 23:00 hour again for past dates. Since September 25, 2026, SPP's 23:00 mid-term load forecast file ends at the hour ending 23:00, and the 23:00 hour's averaged actual first appears in the next day's 00:00 file, so past-date requests now read that file. The day boundary is now calendar-aware, so DST fall-back days return all 25 hours.
* SPP real-time five-minute binding constraints read interval files for recent data and daily files only for complete days, so recent queries return current data, in [#869](https://github.com/gridstatus/gridstatus/pull/869)
* SPP fuel mix combines `Energy Storage Market` and `Energy Storage Self` into a single `Energy Storage` column in [#931](https://github.com/gridstatus/gridstatus/pull/931)

#### AESO

* `AESO.get_transmission_outages` and the wind and solar forecast and actual generation methods now time out stalled downloads after `AESO.REQUEST_TIMEOUT` (10 seconds to connect, 120 seconds per read), the limit `AESO`'s API requests already use. These methods fetch public ets.aeso.ca and aeso.ca files with `requests.get` and `pandas.read_csv(url)` without a timeout, so a connection that stopped responding blocked until the caller gave up. They now raise an error instead.

#### EIA

* `EIA.get_dataset` now raises `NoDataFoundException` when the API returns no rows for the requested window, instead of `KeyError: 'period'`. Requesting a window past the end of published data is a normal condition — EIA's hourly datasets each have their own ragged reporting edge — and callers can now distinguish it from a genuine failure. `EIA.get_facility_fuel` already behaved this way.
* EIA-860M generator data drops rows whose `Plant ID` is blank in [#950](https://github.com/gridstatus/gridstatus/pull/950)

#### ISONE

* ISO-NE historical real-time five-minute LMP requests raise `NoDataFoundException` when every interval download fails, instead of `AttributeError`, in [#927](https://github.com/gridstatus/gridstatus/pull/927)
* `ISONEAPI.get_ancillary_services_strike_prices_day_ahead` handles the API returning strike prices as a list, which made every call fail from October 20, 2026, in [#971](https://github.com/gridstatus/gridstatus/pull/971)

#### IESO

* IESO shadow price `Publish Time` now comes from the file's last modified time, matching the `last_modified` filter, in [#874](https://github.com/gridstatus/gridstatus/pull/874)
* `IESO.get_fuel_mix` ignores the new `control_actions` column in [#920](https://github.com/gridstatus/gridstatus/pull/920)

#### AESO
* `AESO` now uses `America/Edmonton` instead of `US/Mountain`. Alberta stays on UTC-6 year round from November 1, 2026, while `US/Mountain` falls back to UTC-7, so local timestamps from that date would have been an hour behind Alberta's clocks every winter. The two zones agree on every timestamp before November 1, 2026, but timezone-aware columns now have the dtype `datetime64[ns, America/Edmonton]`. `pytz` is now a direct dependency with a floor of 2026.3, the first release with the new rule, because pandas 2 converts time zone names through it.

#### Maintenance

* Removed unused runtime dependencies (`setuptools`, `virtualenv`, `h11`, `zipp`, `filelock`) — none are imported and nothing in the runtime tree requires them, so they no longer ship to consumers. Resolves the `setuptools <79` cap reported in [#901](https://github.com/gridstatus/gridstatus/issues/901).
* Bumped dependencies to patched versions to clear open Dependabot security alerts: runtime `cryptography` (>=48.0.1), `urllib3` (>=2.7.0), `lxml` (>=6.1.0), and `idna` (>=3.15); and dev tooling `jupyterlab`, `jupyter-server`, `notebook`, `nbconvert`, `bleach`, `mistune`, `pillow`, `tornado`, `vcrpy`, and `pytest`.
* Relaxed the `certifi` upper bound so installs can pick up 2026 releases, which drop the distrusted eMudhra emSign roots, in [#973](https://github.com/gridstatus/gridstatus/pull/973)
* Fixed a `timedelta64[ns]` to `timedelta64[h]` conversion error on newer pandas in [#812](https://github.com/gridstatus/gridstatus/pull/812)

## v0.36.0 - April 20, 2026

### Additions (New Features/Datasets)

#### ERCOT
* ERCOT DAM Aggregated ASDC and 3-Day Highest Price SCED datasets in [#853](https://github.com/gridstatus/gridstatus/pull/853)
* ERCOT Operations Messages dataset in [#849](https://github.com/gridstatus/gridstatus/pull/849)

#### PJM
* PJM Emergency Postings dataset in [#847](https://github.com/gridstatus/gridstatus/pull/847)

#### CAISO
* CAISO Daily Storage Report in [#843](https://github.com/gridstatus/gridstatus/pull/843)
* CAISO 7-Day Resource Adequacy Outlook in [#826](https://github.com/gridstatus/gridstatus/pull/826)

#### SPP / SWPW
* SPP Load Forecast and Load Forecast By BAA in [#838](https://github.com/gridstatus/gridstatus/pull/838)
* SPP West (SWPW) Interchange Real-Time scraper in [#834](https://github.com/gridstatus/gridstatus/pull/834)
* SPP VER Curtailments: sum across BAAs and add `by_baa` methods in [#833](https://github.com/gridstatus/gridstatus/pull/833)
* SPP Load and Load By BAA in [#831](https://github.com/gridstatus/gridstatus/pull/831)
* Sum SPP and SWPW Fuel Mixes and add SPP Fuel Mix By BAA in [#832](https://github.com/gridstatus/gridstatus/pull/832)
* SPP Interchange Real-Time scraper in [#822](https://github.com/gridstatus/gridstatus/pull/822)
* SWPW Load in [#830](https://github.com/gridstatus/gridstatus/pull/830)
* SPP Fuel Mix updates, SWPW Fuel Mix, and Rolling Year Support in [#829](https://github.com/gridstatus/gridstatus/pull/829)
* SPP Hourly Load Long Format in [#823](https://github.com/gridstatus/gridstatus/pull/823)

### Fixes

#### ERCOT
* ERCOT Messages fixes in [#852](https://github.com/gridstatus/gridstatus/pull/852)
* Fix SCED Resource AS Offers parsing for NaN prices in [#840](https://github.com/gridstatus/gridstatus/pull/840)

#### CAISO
* Fix CAISO Fuel Regions in [#845](https://github.com/gridstatus/gridstatus/pull/845)
* Fix CAISO ffill back to hourly values in [#844](https://github.com/gridstatus/gridstatus/pull/844)
* Handle all encountered value types in CAISO Daily Storage Report in [#850](https://github.com/gridstatus/gridstatus/pull/850)

#### SPP
* Fix SPP Interchange historical file name for March 2026+ in [#835](https://github.com/gridstatus/gridstatus/pull/835)
* SPP LMP Day Ahead Hourly updates in [#825](https://github.com/gridstatus/gridstatus/pull/825)
* Default to 5 minutes of data for SPP real-time in [#841](https://github.com/gridstatus/gridstatus/pull/841)
* Fill Missing BAA in SPP Short Term Load Forecast and extract filling logic to tested utility in [#837](https://github.com/gridstatus/gridstatus/pull/837)

#### PJM
* PJM Remove "latest" support in [#779](https://github.com/gridstatus/gridstatus/pull/779)
* PJM Transmission Limits remove `none` in [#839](https://github.com/gridstatus/gridstatus/pull/839)

#### AESO
* Add request timeout to AESO `_make_request` in [#824](https://github.com/gridstatus/gridstatus/pull/824)

#### IESO
* IESO fetch with initial jitter in [#821](https://github.com/gridstatus/gridstatus/pull/821)

#### ISONE
* Remove empty contingency name columns for ISONE Binding Constraints in [#820](https://github.com/gridstatus/gridstatus/pull/820)

### General Updates/Codebase Improvements
* Bypass exponential retry when running tests in [#791](https://github.com/gridstatus/gridstatus/pull/791)
* Update dependencies to resolve Dependabot security vulnerabilities in [#828](https://github.com/gridstatus/gridstatus/pull/828)

## v0.35.0 - March 13, 2026

### Additions (New Features/Datasets)

#### ERCOT
* ERCOT LMP by Bus DAM, Shadow Prices DAM, and MCPC DAM in Ercot Scraper in [#815](https://github.com/gridstatus/gridstatus/pull/815)
* ERCOT Settlement Points, Hubs, DC Ties, etc datasets in [#808](https://github.com/gridstatus/gridstatus/pull/808)
* ERCOT SCED Resource AS Offers and AS Offer Updates in [#788](https://github.com/gridstatus/gridstatus/pull/788)
* ERCOT DAM 60 Day ESR Datasets in [#784](https://github.com/gridstatus/gridstatus/pull/784)
* ERCOT SCED 60 Day ESR in [#782](https://github.com/gridstatus/gridstatus/pull/782)
* Add Columns for ERCOT SCED 60 Day Datasets in [#781](https://github.com/gridstatus/gridstatus/pull/781)
* Added Columns for ERCOT SCED 60 Day Datasets in [#797](https://github.com/gridstatus/gridstatus/pull/797)
* Add Curve Type to ERCOT SCED Resource AS Offers 60 Day in [#793](https://github.com/gridstatus/gridstatus/pull/793)
* Add SCED2 Offer Curve to ERCOT SCED Gen Resource in [#764](https://github.com/gridstatus/gridstatus/pull/764)
* ERCOT Load Forecast by Model in [#776](https://github.com/gridstatus/gridstatus/pull/776)
* ERCOT Highest Price as Offer Selected DAM and SCED in [#754](https://github.com/gridstatus/gridstatus/pull/754)
* Add Publish Time to ERCOT AS Total Capability in [#753](https://github.com/gridstatus/gridstatus/pull/753)
* ERCOT DAM AS Price Corrections in [#765](https://github.com/gridstatus/gridstatus/pull/765)

#### MISO
* MISO Real Time Binding Constraints Intraday in [#795](https://github.com/gridstatus/gridstatus/pull/795)
* MISO Multiday Operating Margin Methods in [#778](https://github.com/gridstatus/gridstatus/pull/778)
* Add Battery Storage to MISO Fuel Mix in [#786](https://github.com/gridstatus/gridstatus/pull/786)

#### PJM
* PJM FTR Option Paths, Source Sink Prompt, and Source Sink Non-Prompt in [#800](https://github.com/gridstatus/gridstatus/pull/800)
* PJM Retention Datasets in [#757](https://github.com/gridstatus/gridstatus/pull/757)

#### ISONE
* ISONE Zonal Load Estimated 5 Min in [#801](https://github.com/gridstatus/gridstatus/pull/801)

#### CAISO
* Convert Group to Array Column in CAISO Constraint Datasets in [#818](https://github.com/gridstatus/gridstatus/pull/818)

### Fixes

#### ERCOT
* ERCOT daylight saving time fix in [#816](https://github.com/gridstatus/gridstatus/pull/816)
* Reduce ERCOT 60 Day Disclosure Memory Usage in [#806](https://github.com/gridstatus/gridstatus/pull/806)
* Remove Whitespace from String Columns in ERCOT Shadow Prices DAM in [#813](https://github.com/gridstatus/gridstatus/pull/813)
* Fix publish date type for ERCOT Settlement Points in [#814](https://github.com/gridstatus/gridstatus/pull/814)
* Fix ERCOT Available Seasonal Capacity Forecast for DST Start in [#804](https://github.com/gridstatus/gridstatus/pull/804)
* Telemetered Net Output Fix in [#802](https://github.com/gridstatus/gridstatus/pull/802)
* Use Supplemental Correction Data ERCOT SCED 60 Day in [#799](https://github.com/gridstatus/gridstatus/pull/799)
* Fix Parsing Offline and Online Nonspin Offer Curves ERCOT DAM 60 Day Disclosure in [#796](https://github.com/gridstatus/gridstatus/pull/796)
* Use Fixed ERCOT SCED ESR Data in [#790](https://github.com/gridstatus/gridstatus/pull/790)
* Remove Interval Start and Interval End from ERCOT SCED 60 Day Datasets in [#787](https://github.com/gridstatus/gridstatus/pull/787)
* Remove Interval Start and End from ERCOT SCED ESR in [#785](https://github.com/gridstatus/gridstatus/pull/785)
* Add Timeout for ERCOT API Calls in [#777](https://github.com/gridstatus/gridstatus/pull/777)
* Fix Frequency for ERCOT AS Demand Curves DAM and SCED in [#761](https://github.com/gridstatus/gridstatus/pull/761)
* Fix Filtering for ERCOT AS Demand Curves in [#756](https://github.com/gridstatus/gridstatus/pull/756)
* Update AS Price Corrections to MCPC DAM Price Corrections in [#768](https://github.com/gridstatus/gridstatus/pull/768)
* Fix type annotation for date parameter in _get_document(s) in [#762](https://github.com/gridstatus/gridstatus/pull/762)

#### MISO
* Fix Integer Parsing in MISO Binding Constraints Intraday in [#811](https://github.com/gridstatus/gridstatus/pull/811)
* MISO Binding Constraints Intraday Fixes in [#803](https://github.com/gridstatus/gridstatus/pull/803)
* Update column name in [#789](https://github.com/gridstatus/gridstatus/pull/789)

#### IESO
* Update IESO Ontario Zonal LMP for New XML Schema in [#807](https://github.com/gridstatus/gridstatus/pull/807)
* Fix IESO Load Year Transition in [#767](https://github.com/gridstatus/gridstatus/pull/767)

#### PJM
* Timeout for PJM API Calls in [#780](https://github.com/gridstatus/gridstatus/pull/780)

#### NYISO
* Remove 'latest' Option from NYISO Where Acceptable and Fix NYISO Tests in [#769](https://github.com/gridstatus/gridstatus/pull/769)

#### ISONE
* Fix: only add and sort by ARA if annual in [#760](https://github.com/gridstatus/gridstatus/pull/760)
* Fix: Get all FCM Auctions in [#759](https://github.com/gridstatus/gridstatus/pull/759)
* Use archive date calculation in [#758](https://github.com/gridstatus/gridstatus/pull/758)

#### CAISO
* No Verify SSL for CAISO OASIS in [#772](https://github.com/gridstatus/gridstatus/pull/772)

### General Updates/Codebase Improvements
* Support Python 3.13 / 3.14 in [#763](https://github.com/gridstatus/gridstatus/pull/763)
* Support static types getting inferred from functions decorated with `support_date_range` in [#794](https://github.com/gridstatus/gridstatus/pull/794)
* Fix Version Specifications in [#792](https://github.com/gridstatus/gridstatus/pull/792)
* Documentation Updates in [#770](https://github.com/gridstatus/gridstatus/pull/770), [#771](https://github.com/gridstatus/gridstatus/pull/771), [#773](https://github.com/gridstatus/gridstatus/pull/773), [#774](https://github.com/gridstatus/gridstatus/pull/774)

## v0.34.0 - December 9, 2025

### Additions (New Features/Datasets)

#### ERCOT
* ERCOT AS Reports DAM and SCED in [#749](https://github.com/gridstatus/gridstatus/pull/749)
* ERCOT Hourly, Daily, and Weekly AS Demand Curves in [#743](https://github.com/gridstatus/gridstatus/pull/743)
* ERCOT AS Deployment Factors Weekly RUC in [#744](https://github.com/gridstatus/gridstatus/pull/744)
* ERCOT System Capacity AS Monitor in [#740](https://github.com/gridstatus/gridstatus/pull/740)
* ERCOT Short Term System Adequacy Column Additions in [#734](https://github.com/gridstatus/gridstatus/pull/734)
* ERCOT MCPC DAM in [#735](https://github.com/gridstatus/gridstatus/pull/735)
* ERCOT Real Time Adders RTC+B Trial in [#720](https://github.com/gridstatus/gridstatus/pull/720)
* ERCOT RTC+B Trial Datasets Part Two in [#709](https://github.com/gridstatus/gridstatus/pull/709)
* ERCOT RTC+B Market Trials Part One in [#707](https://github.com/gridstatus/gridstatus/pull/707)

#### MISO
* MISO API Processing Helper Methods in [#727](https://github.com/gridstatus/gridstatus/pull/727)
* MISO API Add Look Ahead Hourly and Outage Forecast in [#726](https://github.com/gridstatus/gridstatus/pull/726)
* MISO API Actual Load Support Local Resource Zone in [#723](https://github.com/gridstatus/gridstatus/pull/723)
* MISO Fuel Mix File Parsing Helper Method in [#729](https://github.com/gridstatus/gridstatus/pull/729)
* Add pricing nodes in MISO API in [#733](https://github.com/gridstatus/gridstatus/pull/733)
* Add actual load and medium term load forecast in MISO API in [#686](https://github.com/gridstatus/gridstatus/pull/686)

#### IESO
* IESO Intertie Limits in [#745](https://github.com/gridstatus/gridstatus/pull/745)

#### ISONE
* ISONE FCM Auctions in [#724](https://github.com/gridstatus/gridstatus/pull/724)
* ISONE Constraints in [#710](https://github.com/gridstatus/gridstatus/pull/710)
* ISO-NE Final Five-Minute Reserve Zone Requirements, Prices, and Designations in [#689](https://github.com/gridstatus/gridstatus/pull/689)
* ISONE Ancillary Service Datasets in [#683](https://github.com/gridstatus/gridstatus/pull/683)

#### PJM
* PJM AS Market Results Historical Hourly in [#685](https://github.com/gridstatus/gridstatus/pull/685)
* Additional PJM datasets in [#698](https://github.com/gridstatus/gridstatus/pull/698)

#### SPP
* SPP Day Ahead and Real Time Binding Constraints in [#706](https://github.com/gridstatus/gridstatus/pull/706)

#### CAISO
* CAISO branch shadow prices in [#697](https://github.com/gridstatus/gridstatus/pull/697)

#### NYISO
* NYISO get methods and tests in [#708](https://github.com/gridstatus/gridstatus/pull/708)

#### EIA
* Support Sikeston Board of Municipal Utilities for EIA Grid Monitor in [#713](https://github.com/gridstatus/gridstatus/pull/713)

### Fixes

#### ERCOT
* Fix ERCOT RTC Datasets for Queries that Span Two Days in [#742](https://github.com/gridstatus/gridstatus/pull/742)
* Change ERCOT Real Time Adders Report ID in [#738](https://github.com/gridstatus/gridstatus/pull/738)
* Handle Renaming of DSTFlag to RepeatedHourFlag in [#736](https://github.com/gridstatus/gridstatus/pull/736)
* Fix ERCOT Highest Price as Offer Selected for DST End 2025 in [#715](https://github.com/gridstatus/gridstatus/pull/715)
* Fix ERCOT wind_actual_and forecast, solar_actual_and_forecast, catch ambiguous times in [#705](https://github.com/gridstatus/gridstatus/pull/705)
* Fix ERCOT Energy Storage Resources and System Load Charging for DST End 2025 in [#703](https://github.com/gridstatus/gridstatus/pull/703)
* ERCOT Capacity DST End Fixes in [#702](https://github.com/gridstatus/gridstatus/pull/702)
* Fix ERCOT Available Seasonal Capacity Forecast for DST End 2025 in [#696](https://github.com/gridstatus/gridstatus/pull/696)
* Fix ERCOT Temperature Forecast by Weather Zone for DST End 2025 in [#694](https://github.com/gridstatus/gridstatus/pull/694)

#### IESO
* Fix IESO Shadow Prices in [#721](https://github.com/gridstatus/gridstatus/pull/721)
* IESO adequacy report last modified only in [#688](https://github.com/gridstatus/gridstatus/pull/688)

#### SPP
* Fix SPP Mid-term Load and Solar + Wind Forecast DST End 2025 in [#717](https://github.com/gridstatus/gridstatus/pull/717)
* SPP Load and Solar and Wind Forecasts Short Term Fix for DST End 2025 in [#716](https://github.com/gridstatus/gridstatus/pull/716)
* SPP Binding Constraint Column Formatting in [#719](https://github.com/gridstatus/gridstatus/pull/719)
* SPP Short Term Load Forecast Add Option to Keep Null Forecast Rows in [#737](https://github.com/gridstatus/gridstatus/pull/737)

#### NYISO
* Fix NYISO Constraints in [#731](https://github.com/gridstatus/gridstatus/pull/731)
* Fix NYISO LMP 15 Minute not on 15 minute intervals in [#691](https://github.com/gridstatus/gridstatus/pull/691)

#### PJM
* PJM Tie Flows 5 Min Fix for DST End 2025 in [#704](https://github.com/gridstatus/gridstatus/pull/704)
* Fix PJM DST transitions in [#701](https://github.com/gridstatus/gridstatus/pull/701)

#### ISONE
* ISONE Capacity Forecast DST Fix in [#700](https://github.com/gridstatus/gridstatus/pull/700)

#### CAISO
* Fix CAISO curtailment DST in [#714](https://github.com/gridstatus/gridstatus/pull/714)

#### AESO
* AESO Solar and Wind Handle DST in [#695](https://github.com/gridstatus/gridstatus/pull/695)

#### MISO
* Update MISO Real Time URLs in [#751](https://github.com/gridstatus/gridstatus/pull/751)
* Update MISO API Retry in [#750](https://github.com/gridstatus/gridstatus/pull/750)
* Fix support date range decorators on miso pricing api in [#690](https://github.com/gridstatus/gridstatus/pull/690)
* Fix miso lmp mapping instead of merge in [#728](https://github.com/gridstatus/gridstatus/pull/728)

#### Other
* Fix NERC ID type enforcement in [#712](https://github.com/gridstatus/gridstatus/pull/712)

### General Updates/Codebase Improvements
* Rename ercot_as_demand_curves in [#747](https://github.com/gridstatus/gridstatus/pull/747)
* Stage RTC+B Changes in [#732](https://github.com/gridstatus/gridstatus/pull/732)
* Migrate AESO Methods to V2 in [#693](https://github.com/gridstatus/gridstatus/pull/693)
* Move Decorator Back to Private Methods in [#692](https://github.com/gridstatus/gridstatus/pull/692)
* Remove Slack Link in [#718](https://github.com/gridstatus/gridstatus/pull/718)
* Update README.md in [#711](https://github.com/gridstatus/gridstatus/pull/711)
* Change download to parse in [#722](https://github.com/gridstatus/gridstatus/pull/722)
* Update in [#739](https://github.com/gridstatus/gridstatus/pull/739)

**Full Changelog**: https://github.com/gridstatus/gridstatus/compare/v0.33.0...v0.34.0

## v0.33.0 - October 9, 2025

### What's Changed
* Add MISO missing Load, Generation, and Interchange APIs in [#678](https://github.com/gridstatus/gridstatus/pull/678)
* Add nuclear energy fuel type to MISO API method in [#681](https://github.com/gridstatus/gridstatus/pull/681)

**Full Changelog**: https://github.com/gridstatus/gridstatus/compare/v0.32.0...v0.33.0

## v0.32.0 - October 7, 2025

### What's Changed
* SPP LMP by Location Use Daily Files in [#654](https://github.com/gridstatus/gridstatus/pull/654)
* NYISO LMP 5 Minute Latest Implementation in [#662](https://github.com/gridstatus/gridstatus/pull/662)
* NYISO LMP Real Time 5 Minute Filtering Fix in [#655](https://github.com/gridstatus/gridstatus/pull/655)
* NYISO Hourly Realtime LMPs in [#656](https://github.com/gridstatus/gridstatus/pull/656)
* NYISO LMP Hourly Add Reference Bus in [#657](https://github.com/gridstatus/gridstatus/pull/657)
* IESO LMP Day Ahead Operating Reserves in [#659](https://github.com/gridstatus/gridstatus/pull/659)
* CAISO System Load and Resource Schedules in [#666](https://github.com/gridstatus/gridstatus/pull/666)
* SPP AS Prices Real Time in [#667](https://github.com/gridstatus/gridstatus/pull/667)
* SPP Market Clearing Datasets in [#673](https://github.com/gridstatus/gridstatus/pull/673)
* MISO Ancillary Services Market Clearing Prices (MCP) in [#669](https://github.com/gridstatus/gridstatus/pull/669)
* Better CAISO No Data Error Handling in [#668](https://github.com/gridstatus/gridstatus/pull/668)
* ERCOT post settlements hourly load in [#658](https://github.com/gridstatus/gridstatus/pull/658)
* Add PJM Regulation Prices (5 min) in [#664](https://github.com/gridstatus/gridstatus/pull/664)
* PJM Regulation Prices test update in [#665](https://github.com/gridstatus/gridstatus/pull/665)
* Fix MISO API SSL Certificates in [#672](https://github.com/gridstatus/gridstatus/pull/672)
* Fix PJM Regulation Prices 5 Min in [#674](https://github.com/gridstatus/gridstatus/pull/674)
* NYISO LMP Round Energy in [#663](https://github.com/gridstatus/gridstatus/pull/663)
* Remove MISO API interval padding with zero '0' in [#675](https://github.com/gridstatus/gridstatus/pull/675)
* Remove verbose from ercot helper function in [#660](https://github.com/gridstatus/gridstatus/pull/660)
* More fixes in [#661](https://github.com/gridstatus/gridstatus/pull/661)

**Full Changelog**: https://github.com/gridstatus/gridstatus/compare/v0.31.0...v0.32.0

## v0.31.0 - August 12, 2025

### What's Changed
* Reduce Error Logging from CAISO in [#583](https://github.com/gridstatus/gridstatus/pull/583)
* Update ERCOT Fuel Mix Detailed in [#584](https://github.com/gridstatus/gridstatus/pull/584)
* IESO New Price Data in [#582](https://github.com/gridstatus/gridstatus/pull/582)
* Explicit columns for IESO Intertie Actuals in [#586](https://github.com/gridstatus/gridstatus/pull/586)
* IESO Transmission Outages in [#585](https://github.com/gridstatus/gridstatus/pull/585)
* IESO Zonal Load in [#588](https://github.com/gridstatus/gridstatus/pull/588)
* IESO Price Location Fix in [#589](https://github.com/gridstatus/gridstatus/pull/589)
* IESO Price Location Fix Again in [#591](https://github.com/gridstatus/gridstatus/pull/591)
* IESO Transmission Limits in [#587](https://github.com/gridstatus/gridstatus/pull/587)
* IESO Market Launch URL in [#592](https://github.com/gridstatus/gridstatus/pull/592)
* IESO Real Time Totals in [#593](https://github.com/gridstatus/gridstatus/pull/593)
* Fix IESO Transmission Outages URLs in [#594](https://github.com/gridstatus/gridstatus/pull/594)
* Adequacy report update in [#590](https://github.com/gridstatus/gridstatus/pull/590)
* IESO Predispatch Prices in [#596](https://github.com/gridstatus/gridstatus/pull/596)
* IESO Renewable forecasts in [#595](https://github.com/gridstatus/gridstatus/pull/595)
* remove date filter in [#599](https://github.com/gridstatus/gridstatus/pull/599)
* IESO LMP Operating Reserves in [#598](https://github.com/gridstatus/gridstatus/pull/598)
* IESO Constraint Shadow Prices in [#597](https://github.com/gridstatus/gridstatus/pull/597)
* IESO Intertie Schedule and Flows Updated in [#600](https://github.com/gridstatus/gridstatus/pull/600)
* IESO Shadow Prices Day Ahead Hourly in [#602](https://github.com/gridstatus/gridstatus/pull/602)
* Fix real time codepath in [#603](https://github.com/gridstatus/gridstatus/pull/603)
* PJM Load Forecast 5 Min in [#601](https://github.com/gridstatus/gridstatus/pull/601)
* ERCOT DAM Total Energy Purchased and Sold in [#604](https://github.com/gridstatus/gridstatus/pull/604)
* Clean up IESO Tests and Methods in [#605](https://github.com/gridstatus/gridstatus/pull/605)
* ERCOT COP Adjustment Period Snapshot in [#606](https://github.com/gridstatus/gridstatus/pull/606)
* PJM 5 minute tie flows in [#607](https://github.com/gridstatus/gridstatus/pull/607)
* ERCOT COP Adjustment Period Data Fixes in [#608](https://github.com/gridstatus/gridstatus/pull/608)
* MISO look ahead hourly in mw in [#610](https://github.com/gridstatus/gridstatus/pull/610)
* Handle Duplicates in ERCOT DAM 60 Day Data in [#609](https://github.com/gridstatus/gridstatus/pull/609)
* ERCOT System Level ESR in [#613](https://github.com/gridstatus/gridstatus/pull/613)
* Add nomogram/branch shadow prices in [#611](https://github.com/gridstatus/gridstatus/pull/611)
* ISONE Load Forecast API in [#612](https://github.com/gridstatus/gridstatus/pull/612)
* AESO API Init in [#615](https://github.com/gridstatus/gridstatus/pull/615)
* make `AESO()` available at top level in [#617](https://github.com/gridstatus/gridstatus/pull/617)
* AESO Pool Price, Forecast Pool Price, and System Marginal Price in [#618](https://github.com/gridstatus/gridstatus/pull/618)
* Some tweaks to AESO interchange and reserves columns in [#620](https://github.com/gridstatus/gridstatus/pull/620)
* MISO Interchange 5 Min in [#619](https://github.com/gridstatus/gridstatus/pull/619)
* Add in 30 day rolling average in pool price in [#621](https://github.com/gridstatus/gridstatus/pull/621)
* AESO load and load forecast in [#622](https://github.com/gridstatus/gridstatus/pull/622)
* AESO Unit Status in [#624](https://github.com/gridstatus/gridstatus/pull/624)
* AESO System Marginal Price timeseries in [#623](https://github.com/gridstatus/gridstatus/pull/623)
* AESO Generator Outages in [#625](https://github.com/gridstatus/gridstatus/pull/625)
* MISO Interchange Hourly in [#626](https://github.com/gridstatus/gridstatus/pull/626)
* Add CAISO Wind and Solar RTD, RTPD Forecasts and Actuals in [#627](https://github.com/gridstatus/gridstatus/pull/627)
* NYISO BTM Solar Forecast Publish Time in [#630](https://github.com/gridstatus/gridstatus/pull/630)
* AESO Tx Outages in [#628](https://github.com/gridstatus/gridstatus/pull/628)
* AESO Renewables Forecasts in [#631](https://github.com/gridstatus/gridstatus/pull/631)
* CAISO Curtailment Report Update in [#629](https://github.com/gridstatus/gridstatus/pull/629)
* Fix `make docs` warnings in [#614](https://github.com/gridstatus/gridstatus/pull/614)
* Hardcode SPP List of Hubs and Interfaces in [#632](https://github.com/gridstatus/gridstatus/pull/632)
* IESO Predispatch in [#634](https://github.com/gridstatus/gridstatus/pull/634)
* AESO Daily Average Price in [#635](https://github.com/gridstatus/gridstatus/pull/635)
* Separate AESO generation actuals from forecasts in [#636](https://github.com/gridstatus/gridstatus/pull/636)
* Fix missing NYISO ICAP market report for December 2023 in [#633](https://github.com/gridstatus/gridstatus/pull/633)
* PJM Instantaneous Dispatch Rates in [#637](https://github.com/gridstatus/gridstatus/pull/637)
* IESO Safe Parsing to Fix Missing Values in [#638](https://github.com/gridstatus/gridstatus/pull/638)
* Fix CAISO Curtailment for July 2025 in [#640](https://github.com/gridstatus/gridstatus/pull/640)
* Add PJM Transfer Limits, Tie Flows, Scheduled Tie Flows, and more in [#639](https://github.com/gridstatus/gridstatus/pull/639)
* Fix PJM Regulation Market Monthly Column in [#642](https://github.com/gridstatus/gridstatus/pull/642)
* PJM List Datasets in [#641](https://github.com/gridstatus/gridstatus/pull/641)
* some PJM dataset date handling in [#644](https://github.com/gridstatus/gridstatus/pull/644)
* Add back peak time in [#645](https://github.com/gridstatus/gridstatus/pull/645)
* PJM list dataset column ordering in [#646](https://github.com/gridstatus/gridstatus/pull/646)
* Fix CAISO Curtailment Parsing Again in [#643](https://github.com/gridstatus/gridstatus/pull/643)
* add blank header to MISO IxQ `request` in [#648](https://github.com/gridstatus/gridstatus/pull/648)
* Update utils.py in [#651](https://github.com/gridstatus/gridstatus/pull/651)


**Full Changelog**: https://github.com/gridstatus/gridstatus/compare/v0.30.1...v0.31.0

## v0.30.1 - April 22, 2025

### What's Changed

* Fix PyPI Publishing in [#581](https://github.com/gridstatus/gridstatus/pull/581)

## v0.30.0 - April 18, 2025

### What's Changed

* Add py.typed File in [#531](https://github.com/gridstatus/gridstatus/pull/531)
* Add NYISO interconnection queue cluster projects in [#537](https://github.com/gridstatus/gridstatus/pull/537)
* ERCOT 60 Day DAM Disclosure Additions in [#533](https://github.com/gridstatus/gridstatus/pull/533)
* Fix ERCOT 60 Day DAM Columns in [#538](https://github.com/gridstatus/gridstatus/pull/538)
* ISONE Interchange Data in [#540](https://github.com/gridstatus/gridstatus/pull/540)
* CAISO GHG component of LMP in [#529](https://github.com/gridstatus/gridstatus/pull/529)
* ERCOT Solar and Wind Actual and Forecast Hourly Reports Update in [#541](https://github.com/gridstatus/gridstatus/pull/541)
* PJM Area Control Error in [#542](https://github.com/gridstatus/gridstatus/pull/542)
* NYISO Interface Flows and Lake Erie Circulation in [#539](https://github.com/gridstatus/gridstatus/pull/539)
* IESO MCP and HOEP in [#543](https://github.com/gridstatus/gridstatus/pull/543)
* ERCOT API SCED 60 Day Disclosure in [#545](https://github.com/gridstatus/gridstatus/pull/545)
* MISO Look Ahead outages in [#546](https://github.com/gridstatus/gridstatus/pull/546)
* EIA Generators in [#544](https://github.com/gridstatus/gridstatus/pull/544)
* ISONE Real Time Hourly LMPs in [#547](https://github.com/gridstatus/gridstatus/pull/547)
* Ercot Fuel Mix Detailed in [#550](https://github.com/gridstatus/gridstatus/pull/550)
* EIA Generators Fix Data Types in [#549](https://github.com/gridstatus/gridstatus/pull/549)
* ISONE 5 Min LMPs (via API) in [#551](https://github.com/gridstatus/gridstatus/pull/551)
* ERCOT AS Reports Bid Curve Column Type Update in [#552](https://github.com/gridstatus/gridstatus/pull/552)
* PJM dispatch reserves in [#553](https://github.com/gridstatus/gridstatus/pull/553)
* Keep reserve type in [#554](https://github.com/gridstatus/gridstatus/pull/554)
* Remove missing column in SPP interconnection queue in [#556](https://github.com/gridstatus/gridstatus/pull/556)
* CAISO Scheduling Point / Tie Combo LMPs in [#555](https://github.com/gridstatus/gridstatus/pull/555)
* CAISO Hasp LMP in [#557](https://github.com/gridstatus/gridstatus/pull/557)
* NYISO AS Prices in [#558](https://github.com/gridstatus/gridstatus/pull/558)
* EIA Handle More Fuel Mix Types in [#559](https://github.com/gridstatus/gridstatus/pull/559)
* CAISO 15 Min Tie Flows and Renewable Forecast in [#561](https://github.com/gridstatus/gridstatus/pull/561)
* Consistent SCED Timestamp Column Naming in [#560](https://github.com/gridstatus/gridstatus/pull/560)
* ERCOT SCED Timestamp Column Rename Fix in [#562](https://github.com/gridstatus/gridstatus/pull/562)
* Replace tabula (java) dependency in [#563](https://github.com/gridstatus/gridstatus/pull/563)
* Specify Format for PJM Datetimes in [#565](https://github.com/gridstatus/gridstatus/pull/565)
* MISO Load Zonal Hourly in [#567](https://github.com/gridstatus/gridstatus/pull/567)
* MISO Zonal Load Numeric Cols in [#568](https://github.com/gridstatus/gridstatus/pull/568)
* Security Updates April 2025 in [#566](https://github.com/gridstatus/gridstatus/pull/566)
* Historical data for MISO Zonal Load in [#569](https://github.com/gridstatus/gridstatus/pull/569)
* PJM Regulation Market in [#564](https://github.com/gridstatus/gridstatus/pull/564)
* PJM Round before Pivot in [#570](https://github.com/gridstatus/gridstatus/pull/570)
* ISONE Capacity 7 Day in [#572](https://github.com/gridstatus/gridstatus/pull/572)
* IESO Resource Adequacy Retry Logic in [#573](https://github.com/gridstatus/gridstatus/pull/573)
* IESO HOEP Real Time Fix Duplicates in [#576](https://github.com/gridstatus/gridstatus/pull/576)
* PJM LMP Real Time Hourly Unverified in [#575](https://github.com/gridstatus/gridstatus/pull/575)
* Revert "IESO HOEP Real Time Fix Duplicates" but Keep Test Updates in [#578](https://github.com/gridstatus/gridstatus/pull/578)
* Use params for caiso load forecast in [#577](https://github.com/gridstatus/gridstatus/pull/577)
* IESO Forecast Surplus Baseload in [#579](https://github.com/gridstatus/gridstatus/pull/579)
* IESO Intertie Actual Schedule Flow Hourly in [#580](https://github.com/gridstatus/gridstatus/pull/580)



## v0.29.1 - January 26, 2025

* PJM Hourly Demand Bid Data [#527](https://github.com/gridstatus/gridstatus/pull/527)
* feat(ENG 1120): Expand CAISO Load Forecast [#522](https://github.com/gridstatus/gridstatus/pull/522)
* Update Docs and README [#526](https://github.com/gridstatus/gridstatus/pull/525)
* Add CITATION.CFF and Script to Bump Version [#526](https://github.com/gridstatus/gridstatus/pull/526)
* Add read_csv Kwargs for ERCOT read_doc [#528](https://github.com/gridstatus/gridstatus/pull/528)
* upgrade lxml to 5.3.0 [#530](https://github.com/gridstatus/gridstatus/pull/530)
* Query current day data from real-time hourly market in ISO-NE [#532](https://github.com/gridstatus/gridstatus/pull/532)


## v0.29.0 - January 15, 2025

### Additions (New Features/Datasets)
* Add 5 Minute PJM Solar and Wind Forecast in [#446](https://github.com/gridstatus/gridstatus/pull/446)
* Add PJM IT SCED LMP 5 Minute in [#450](https://github.com/gridstatus/gridstatus/pull/450)
* Add ISO New England API Integration and Initial Datasets in [#452](https://github.com/gridstatus/gridstatus/pull/452)
* MISO Outages Forecast and Actuals Estimated in [#457](https://github.com/gridstatus/gridstatus/pull/457)
* ISONE Load Forecasts in [#460](https://github.com/gridstatus/gridstatus/pull/460)
* ERCOT DAM 60d AS Offers Data in [#464](https://github.com/gridstatus/gridstatus/pull/464)
* PJM Constraints Datasets in [#472](https://github.com/gridstatus/gridstatus/pull/472)
* MISO Constraints in [#476](https://github.com/gridstatus/gridstatus/pull/476)
* ISONE Hourly System Load in [#490](https://github.com/gridstatus/gridstatus/pull/490)
* IESO Resource Adequacy Report in [#482](https://github.com/gridstatus/gridstatus/pull/482)
* MISO API Pricing Data in [#493](https://github.com/gridstatus/gridstatus/pull/493)
* ERCOT Indicative LMPs in [#504](https://github.com/gridstatus/gridstatus/pull/504)
* PJM Settlements Verified LMPS in [#509](https://github.com/gridstatus/gridstatus/pull/509)
* PJM Settlements Verified Hourly LMPs in [#514](https://github.com/gridstatus/gridstatus/pull/514)
* NYISO Zonal Load Forecast in [#519](https://github.com/gridstatus/gridstatus/pull/519)

### Fixes
* Fix ERCOT API Hourly Solar and Wind Tests in [#449](https://github.com/gridstatus/gridstatus/pull/449)
* Resolve undated times correctly and bust cloudfront cache in [#451](https://github.com/gridstatus/gridstatus/pull/451)
* Fix ISONE API methods in [#454](https://github.com/gridstatus/gridstatus/pull/454)
* MISO Outages Fix for Missing Columns in [#459](https://github.com/gridstatus/gridstatus/pull/459)
* Add small fix to ERCOT temp method in [#463](https://github.com/gridstatus/gridstatus/pull/463)
* * Update to all IESO public report links in [#465](https://github.com/gridstatus/gridstatus/pull/465)
* ERCOT DAM LMP By Bus DST Fix in [#467](https://github.com/gridstatus/gridstatus/pull/467)
* DST Fix for energy_storage_resources in [#469](https://github.com/gridstatus/gridstatus/pull/469)
* ERCOT Fix Real Time AS Monitor, Real Time System Conditions, and Forecasts Publish Dates DST Issue in [#468](https://github.com/gridstatus/gridstatus/pull/468)
* ISO NE fuel mix 2024 fallback transition time fix in [#471](https://github.com/gridstatus/gridstatus/pull/471)
* SPP 5 Minute Dataset DST End Fixes in [#470](https://github.com/gridstatus/gridstatus/pull/470)
* Fix ERCOT AS Reports for DST in [#473](https://github.com/gridstatus/gridstatus/pull/473)
* Fix for ERCOT DAM AS Offers with Repeated Offers in [#474](https://github.com/gridstatus/gridstatus/pull/474)
* EIA Fix Grid Monitor (CO2 Emissions) in [#483](https://github.com/gridstatus/gridstatus/pull/483)
* Fix Tests for is_today and is_yesterday in [#489](https://github.com/gridstatus/gridstatus/pull/489)
* adequacy report columns in [#499](https://github.com/gridstatus/gridstatus/pull/499)
* Disambiguate `last_modified` timezone better in [#502](https://github.com/gridstatus/gridstatus/pull/502)
* * Update url base for caiso outlook in [#503](https://github.com/gridstatus/gridstatus/pull/503)
* Fix ERCOT Tests in [#507](https://github.com/gridstatus/gridstatus/pull/507)
* IESO Adequacy Forecast Report fixes in [#512](https://github.com/gridstatus/gridstatus/pull/512)
* * Update NYISO data sources in [#517](https://github.com/gridstatus/gridstatus/pull/517)
* Fix CAISO Generator Outages in [#520](https://github.com/gridstatus/gridstatus/pull/520)

### General Updates/Codebase Improvements

* Change Processing of Bid Curve to Array of Arrays in [#453](https://github.com/gridstatus/gridstatus/pull/453)
* Add mypy to work toward type safety in [#456](https://github.com/gridstatus/gridstatus/pull/456)
* ruff format over black in [#455](https://github.com/gridstatus/gridstatus/pull/455)
* Rename to Generation Outages MISO in [#461](https://github.com/gridstatus/gridstatus/pull/461)
* Raise NoDataFoundException When ERCOT Documents are Not Found in [#462](https://github.com/gridstatus/gridstatus/pull/462)
* Bump the pip group across 1 directory with 3 updates in [#458](https://github.com/gridstatus/gridstatus/pull/458)
* Update EIA Fuel Mix for New Power Storage Columns in [#475](https://github.com/gridstatus/gridstatus/pull/475)
* Remove ErcotAPI Dependency on GitHub File in [#477](https://github.com/gridstatus/gridstatus/pull/477)
* tune testing config in [#478](https://github.com/gridstatus/gridstatus/pull/478)
* Rename MISO LMP Weekly to Real Time 5 Min Final in [#479](https://github.com/gridstatus/gridstatus/pull/479)
* EIA Regional Data Keep NAs in [#485](https://github.com/gridstatus/gridstatus/pull/485)
* ERCOT Updates for Request Kwargs in [#484](https://github.com/gridstatus/gridstatus/pull/484)
* Ignore fixtures in [#491](https://github.com/gridstatus/gridstatus/pull/491)
* IESO Public Certificates in [#496](https://github.com/gridstatus/gridstatus/pull/496)
* Rename Columns for PJM Load Forecast Hourly in [#498](https://github.com/gridstatus/gridstatus/pull/498)
* rename to `load forecast` in [#501](https://github.com/gridstatus/gridstatus/pull/501)
* VCR Filter Headers in [#492](https://github.com/gridstatus/gridstatus/pull/492)
* VCR Setup (Part 1) in [#497](https://github.com/gridstatus/gridstatus/pull/497)
* Remove date parameter in [#510](https://github.com/gridstatus/gridstatus/pull/510)
* Change Bulk Download Default to True in [#508](https://github.com/gridstatus/gridstatus/pull/508)
* Typehints for EMIL for ERCOT Capacity Outages in [#513](https://github.com/gridstatus/gridstatus/pull/513)
* Update EIA Fuel Mix for Geothermal and Other Energy Storage in [#518](https://github.com/gridstatus/gridstatus/pull/518)
* Support Multiple API Keys for MISO API in [#516](https://github.com/gridstatus/gridstatus/pull/516)

## v0.28.0 - October 3, 2024

### Breaking Changes

- PJM requires an `api_key` on initialization (can be set as `PJM_API_KEY` environment variable)

### Non-Breaking Changes

- Added more methods to the `ErcotAPI` class which uses the new [Ercot API](https://data.ercot.com/) for fetching data
  - Eventually, the `ErcotAPI` will be the primary way to fetch data from ERCOT, but for now, we still need the `Ercot` class because the new API doesn't support all datasets.
- Add `pjm.get_gen_outages_by_type` to get generation outage data
- Flips the congestion sign on NYISO to be consistent with other ISOs. In the NYISO raw data, a negative congestion value means a higher LMP, which is the opposite of other ISOs. We flip the sign so that a negative congestion value means a lower LMP as it does in other ISOs.
- Adds ERCOT unplanned system outages (`ERCOT().get_unplanned_system_outages`)

## v0.27.0 - Mar 4, 2024

### Breaking Changes

- Dropped support for pandas < 2

## v0.26.0 - Feb 27, 2024

- Last release supporting pandas <2
- Add ERCOT DAM System Lambda (`ercot.get_dam_system_lambda`)
- Add ISONE solar and wind forecasts (`isone.get_solar_forecast` and `isone.get_wind_forecast`)

## v0.25.0 - Feb 20, 2024

### Development

- Added support for using poetry for dependency management for local development
- Dropped support for Python 3.8

### SPP

- Add `spp.get_solar_and_wind_forecast_short_term` and `spp.get_solar_and_wind_forecast_mid_term` for solar and wind forecasts
- Add `spp.get_load_forecast_short_term` and `spp.get_load_forecast_long_term` for load forecasts
  - This overlaps with the existing `spp.get_load_forecast` method, which we want to eventually remove in favor of these two methods.
- Add support for operating reserves

### EIA

- Add support to specify facets in get_dataset

### ERCOT

- Added initial support for using the ERCOT API


## v0.24.0 - Dec 27, 2023

### ERCOT

- Add `ercot.get_energy_storage_resources`
- Add support for RTM and DAM price correction datasets
- Add System Lambda
- Add support for RTM and DAM price correction datasets
- Add support for electrical bus and settlement point LMPS

## SPP

- Add support for generation capacity on outage
- Add support for SPP WEIS Real Time LMP
- Add "Status (Original)" column to interconnection queue data

### EIA

- Add `EIA.get_grid_monitor` dataset with hourly BA and Region emission data

### CAISO

- Improve CAISO curtailed non-operational generator report

### ISONE

- Parse ISONE interconnection queue project status columns

### PJM

- Update PJM `get_lmp` to return columns `Location Id`, `Location Name`, `Location Short Name` to avoid ambiguity.

### Breaking Changes

- `PJM.get_lmp` no longer return `Location`. That value is now `Location Id`.

### Bug Fixes

- Assorted DST handling fixes
- Ensure `sleep` parameter is handled correctly on all CAISO methods

## v0.23.0 - Sept 12, 2023

### ERCOT

- Support ECRS in ERCOT 60 Day DAM and SCED Reports
- Handle Energy Weighted Load Zone prices in real time SPPs
- Add ERCOT hourly wind forecast report
- Add ERCOT hourly solar forecast report
- Add `Ercot.get_60_day_sced_disclosure`
- Add `Ercot.get_60_day_dam_disclosure`
- Add support for specifying `forecast_type` to `Ercot.get_load_forecast`
- Add ERCOT System Lambda

### MISO

- Add support for historical DAM LMP

### EIA

- Add wholesale petroleum and natural gas daily spot prices.
- Add weekly spot prices and export totals for coal.
- Add handler for hourly fuel type data

## v0.22.0 - July 3rd, 2023

### EIA

- Add EIA 930 Region Data

### NYISO

- Add NYISO BTM Solar Estimated Actuals and Forecast

#### `NYISO.get_btm_solar` and `NYISO.get_btm_solar_forecast`

```python
>>> import gridstatus
>>> iso = gridstatus.NYISO()
>>> iso.get_btm_solar("June 11, 2023")
Zone Name                      Time            Interval Start              Interval End   SYSTEM  CAPITL  CENTRL  DUNWOD  GENESE  HUD VL  LONGIL  MHK VL  MILLWD  N.Y.C.  NORTH    WEST
0         2023-06-11 00:00:00-04:00 2023-06-11 00:00:00-04:00 2023-06-11 01:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
1         2023-06-11 01:00:00-04:00 2023-06-11 01:00:00-04:00 2023-06-11 02:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
2         2023-06-11 02:00:00-04:00 2023-06-11 02:00:00-04:00 2023-06-11 03:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
3         2023-06-11 03:00:00-04:00 2023-06-11 03:00:00-04:00 2023-06-11 04:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
4         2023-06-11 04:00:00-04:00 2023-06-11 04:00:00-04:00 2023-06-11 05:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
5         2023-06-11 05:00:00-04:00 2023-06-11 05:00:00-04:00 2023-06-11 06:00:00-04:00    75.52   12.19    5.50    3.67    2.08   15.78   15.61    5.89    3.28    9.69   0.78    1.04
6         2023-06-11 06:00:00-04:00 2023-06-11 06:00:00-04:00 2023-06-11 07:00:00-04:00   347.14   52.22   45.36   11.78   18.37   52.20   74.82   27.10   10.11   37.13   4.66   13.39
7         2023-06-11 07:00:00-04:00 2023-06-11 07:00:00-04:00 2023-06-11 08:00:00-04:00   788.84  125.11  124.73   20.72   49.13  112.00  156.17   66.83   17.01   74.25  12.32   30.57
8         2023-06-11 08:00:00-04:00 2023-06-11 08:00:00-04:00 2023-06-11 09:00:00-04:00  1395.50  227.98  215.17   33.37   94.92  193.29  257.88  115.29   26.72  145.15  20.32   65.42
9         2023-06-11 09:00:00-04:00 2023-06-11 09:00:00-04:00 2023-06-11 10:00:00-04:00  2014.96  306.60  293.56   51.34  174.35  276.94  365.60  183.85   39.87  200.26  25.91   96.69
10        2023-06-11 10:00:00-04:00 2023-06-11 10:00:00-04:00 2023-06-11 11:00:00-04:00  2306.05  348.82  340.06   59.35  182.55  343.69  434.15  204.78   47.16  231.68  28.26   85.54
11        2023-06-11 11:00:00-04:00 2023-06-11 11:00:00-04:00 2023-06-11 12:00:00-04:00  2439.62  369.00  352.69   67.57  178.53  377.96  448.25  218.69   53.78  234.90  29.94  108.32
12        2023-06-11 12:00:00-04:00 2023-06-11 12:00:00-04:00 2023-06-11 13:00:00-04:00  2349.02  354.48  380.95   63.44  189.94  375.69  382.82  202.08   51.89  192.66  30.75  124.32
13        2023-06-11 13:00:00-04:00 2023-06-11 13:00:00-04:00 2023-06-11 14:00:00-04:00  2327.69  355.53  371.23   63.31  191.67  367.02  357.35  207.27   51.31  220.16  29.14  113.71
14        2023-06-11 14:00:00-04:00 2023-06-11 14:00:00-04:00 2023-06-11 15:00:00-04:00  2140.92  351.56  327.50   57.41  160.82  321.22  371.84  179.71   45.78  189.81  28.62  106.64
15        2023-06-11 15:00:00-04:00 2023-06-11 15:00:00-04:00 2023-06-11 16:00:00-04:00  1867.62  315.60  278.65   48.75  148.26  280.73  336.48  159.72   39.59  123.01  23.29  113.56
16        2023-06-11 16:00:00-04:00 2023-06-11 16:00:00-04:00 2023-06-11 17:00:00-04:00  1398.35  210.26  201.51   44.52   89.49  213.19  259.28  121.72   34.65  148.77  15.57   59.37
17        2023-06-11 17:00:00-04:00 2023-06-11 17:00:00-04:00 2023-06-11 18:00:00-04:00   913.03  121.45  145.47   27.15   58.16  130.41  198.08   70.26   21.10  104.86   9.42   26.67
18        2023-06-11 18:00:00-04:00 2023-06-11 18:00:00-04:00 2023-06-11 19:00:00-04:00   430.10   50.69   73.40   11.67   26.66   56.74   96.53   39.34    9.02   48.95   3.84   13.26
19        2023-06-11 19:00:00-04:00 2023-06-11 19:00:00-04:00 2023-06-11 20:00:00-04:00   107.35   11.48   21.66    2.37    9.35   14.07   22.17   10.27    2.04    8.60   1.04    4.30
20        2023-06-11 20:00:00-04:00 2023-06-11 20:00:00-04:00 2023-06-11 21:00:00-04:00     3.02    0.28    0.96    0.02    0.65    0.15    0.04    0.47    0.02    0.10   0.07    0.27
21        2023-06-11 21:00:00-04:00 2023-06-11 21:00:00-04:00 2023-06-11 22:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
22        2023-06-11 22:00:00-04:00 2023-06-11 22:00:00-04:00 2023-06-11 23:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
23        2023-06-11 23:00:00-04:00 2023-06-11 23:00:00-04:00 2023-06-12 00:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
>>> iso.get_btm_solar_forecast("today")
Zone Name                      Time            Interval Start              Interval End   SYSTEM  CAPITL  CENTRL  DUNWOD  GENESE  HUD VL  LONGIL  MHK VL  MILLWD  N.Y.C.  NORTH    WEST
0         2023-06-13 00:00:00-04:00 2023-06-13 00:00:00-04:00 2023-06-13 01:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
1         2023-06-13 01:00:00-04:00 2023-06-13 01:00:00-04:00 2023-06-13 02:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
2         2023-06-13 02:00:00-04:00 2023-06-13 02:00:00-04:00 2023-06-13 03:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
3         2023-06-13 03:00:00-04:00 2023-06-13 03:00:00-04:00 2023-06-13 04:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
4         2023-06-13 04:00:00-04:00 2023-06-13 04:00:00-04:00 2023-06-13 05:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
5         2023-06-13 05:00:00-04:00 2023-06-13 05:00:00-04:00 2023-06-13 06:00:00-04:00    57.32    3.63    9.98    2.10    3.93   10.66   11.98    3.31    2.01    8.07   0.29    1.38
6         2023-06-13 06:00:00-04:00 2023-06-13 06:00:00-04:00 2023-06-13 07:00:00-04:00   303.31   20.29   58.09    8.74   43.44   41.10   49.31   26.08    7.01   32.98   1.63   14.66
7         2023-06-13 07:00:00-04:00 2023-06-13 07:00:00-04:00 2023-06-13 08:00:00-04:00   799.45   56.94  157.19   21.35  119.39   99.10  120.88   75.64   15.77   84.06   3.72   45.43
8         2023-06-13 08:00:00-04:00 2023-06-13 08:00:00-04:00 2023-06-13 09:00:00-04:00  1395.52  108.66  264.74   31.27  177.04  170.41  234.83  129.29   23.84  162.06   7.32   86.08
9         2023-06-13 09:00:00-04:00 2023-06-13 09:00:00-04:00 2023-06-13 10:00:00-04:00  1894.43  161.33  333.21   39.50  214.77  227.34  335.53  180.70   30.16  238.29  10.76  122.86
10        2023-06-13 10:00:00-04:00 2023-06-13 10:00:00-04:00 2023-06-13 11:00:00-04:00  2212.83  201.05  351.76   46.03  236.31  259.80  416.81  216.86   34.63  288.12  13.13  148.32
11        2023-06-13 11:00:00-04:00 2023-06-13 11:00:00-04:00 2023-06-13 12:00:00-04:00  2404.65  229.98  354.43   53.17  240.34  290.11  481.46  238.53   39.90  305.56  14.55  156.63
12        2023-06-13 12:00:00-04:00 2023-06-13 12:00:00-04:00 2023-06-13 13:00:00-04:00  2508.15  245.19  352.06   61.52  241.77  326.65  506.34  251.76   46.07  307.98  15.72  153.11
13        2023-06-13 13:00:00-04:00 2023-06-13 13:00:00-04:00 2023-06-13 14:00:00-04:00  2564.26  260.66  349.02   67.90  238.71  352.04  514.83  256.89   51.74  301.20  17.23  154.05
14        2023-06-13 14:00:00-04:00 2023-06-13 14:00:00-04:00 2023-06-13 15:00:00-04:00  2499.92  278.79  338.70   69.54  216.72  355.34  501.53  254.09   53.64  279.68  17.90  134.01
15        2023-06-13 15:00:00-04:00 2023-06-13 15:00:00-04:00 2023-06-13 16:00:00-04:00  2259.78  272.63  315.10   60.82  186.29  325.26  447.05  245.04   47.69  241.39  16.73  101.79
16        2023-06-13 16:00:00-04:00 2023-06-13 16:00:00-04:00 2023-06-13 17:00:00-04:00  1784.95  229.94  259.40   44.24  145.55  246.00  343.06  222.07   35.28  180.64  13.31   65.47
17        2023-06-13 17:00:00-04:00 2023-06-13 17:00:00-04:00 2023-06-13 18:00:00-04:00  1160.11  152.03  182.57   25.18  103.51  145.48  194.02  182.51   19.87  107.41   8.26   39.27
18        2023-06-13 18:00:00-04:00 2023-06-13 18:00:00-04:00 2023-06-13 19:00:00-04:00   560.83   68.22   94.70   10.73   56.33   57.70   78.98  115.41    8.11   45.81   3.80   21.05
19        2023-06-13 19:00:00-04:00 2023-06-13 19:00:00-04:00 2023-06-13 20:00:00-04:00   160.49   20.51   28.38    2.26   16.44   13.18   18.44   41.29    1.71    9.91   1.33    7.07
20        2023-06-13 20:00:00-04:00 2023-06-13 20:00:00-04:00 2023-06-13 21:00:00-04:00    13.85    1.11    2.52    0.03    1.68    0.20    0.22    6.62    0.02    0.57   0.10    0.79
21        2023-06-13 21:00:00-04:00 2023-06-13 21:00:00-04:00 2023-06-13 22:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
22        2023-06-13 22:00:00-04:00 2023-06-13 22:00:00-04:00 2023-06-13 23:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
23        2023-06-13 23:00:00-04:00 2023-06-13 23:00:00-04:00 2023-06-14 00:00:00-04:00     0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00    0.00   0.00    0.00
```

### SPP

- Update to new SPP URLs

### Ercot

- Add Hourly Weather and Forecast Zone Loads ERCOT
- Add new ERCOT AS ECRS product
- Add `Ercot.get_as_monitor()`
- Add `Ercot.get_real_time_system_conditions()`
- Add `Ercot.get_unplanned_resource_outages()`
- Add `Ercot.get_highest_price_as_offer_selected()`
- Add `Ercot.get_as_reports()`
- Add `Ercot.get_hourly_resource_outage_capacity()`

#### `ERCOT.get_load_by_weather_zone`

```python
>>> import gridstatus
>>> iso = gridstatus.Ercot()
>>> iso.get_load_by_weather_zone("today")
                        Time            Interval Start              Interval End     COAST     EAST  FAR_WEST    NORTH   NORTH_C  SOUTHERN  SOUTH_C     WEST     TOTAL
0  2023-05-29 00:00:00-05:00 2023-05-29 00:00:00-05:00 2023-05-29 01:00:00-05:00  12802.47  1521.40   5502.14  1135.57  11420.05   3465.99  6992.00  1136.75  43976.38
1  2023-05-29 01:00:00-05:00 2023-05-29 01:00:00-05:00 2023-05-29 02:00:00-05:00  12290.54  1416.19   5388.76  1078.17  10732.84   3260.38  6566.67  1221.94  41955.50
2  2023-05-29 02:00:00-05:00 2023-05-29 02:00:00-05:00 2023-05-29 03:00:00-05:00  11883.53  1341.91   5433.55  1053.20  10243.94   3122.02  6322.52  1136.98  40537.65
3  2023-05-29 03:00:00-05:00 2023-05-29 03:00:00-05:00 2023-05-29 04:00:00-05:00  11635.55  1281.43   5488.97  1065.24   9821.62   3041.44  6151.03  1028.75  39514.03
4  2023-05-29 04:00:00-05:00 2023-05-29 04:00:00-05:00 2023-05-29 05:00:00-05:00  11563.59  1260.45   5513.39  1086.53   9813.76   3009.98  6106.10   958.43  39312.23
5  2023-05-29 05:00:00-05:00 2023-05-29 05:00:00-05:00 2023-05-29 06:00:00-05:00  11546.74  1312.40   5483.92  1116.81   9868.26   3083.50  6154.60   987.59  39553.82
6  2023-05-29 06:00:00-05:00 2023-05-29 06:00:00-05:00 2023-05-29 07:00:00-05:00  11472.33  1337.69   5498.00  1078.45   9950.64   3080.14  6241.64  1087.81  39746.69
7  2023-05-29 07:00:00-05:00 2023-05-29 07:00:00-05:00 2023-05-29 08:00:00-05:00  11597.62  1394.89   5505.14  1044.43  10157.48   3193.75  6351.98  1103.64  40348.91
8  2023-05-29 08:00:00-05:00 2023-05-29 08:00:00-05:00 2023-05-29 09:00:00-05:00  12191.42  1515.69   5543.69  1075.54  10948.29   3339.00  6676.52  1054.30  42344.45
9  2023-05-29 09:00:00-05:00 2023-05-29 09:00:00-05:00 2023-05-29 10:00:00-05:00  13055.09  1655.85   5638.38  1128.50  12185.78   3698.18  7186.46  1124.93  45673.17
10 2023-05-29 10:00:00-05:00 2023-05-29 10:00:00-05:00 2023-05-29 11:00:00-05:00  13936.82  1782.10   5711.86  1201.75  13608.80   4035.68  7758.54  1216.78  49252.32
11 2023-05-29 11:00:00-05:00 2023-05-29 11:00:00-05:00 2023-05-29 12:00:00-05:00  14686.72  1915.27   5815.34  1310.87  14806.77   4373.96  8346.08  1258.92  52513.94
12 2023-05-29 12:00:00-05:00 2023-05-29 12:00:00-05:00 2023-05-29 13:00:00-05:00  15401.73  2037.31   5880.35  1383.49  15928.52   4634.32  8845.87  1346.79  55458.39
>>>
```

#### `ERCOT.get_load_by_forecast_zone`

```python
>>> import gridstatus
>>> iso = gridstatus.Ercot()
>>> iso.get_load_by_forecast_zone("today")
                        Time            Interval Start              Interval End     NORTH     SOUTH     WEST   HOUSTON     TOTAL
0  2023-05-29 00:00:00-05:00 2023-05-29 00:00:00-05:00 2023-05-29 01:00:00-05:00  13527.07  11281.31  6814.18  12353.81  43976.38
1  2023-05-29 01:00:00-05:00 2023-05-29 01:00:00-05:00 2023-05-29 02:00:00-05:00  12712.64  10663.39  6719.82  11859.64  41955.50
2  2023-05-29 02:00:00-05:00 2023-05-29 02:00:00-05:00 2023-05-29 03:00:00-05:00  12136.45  10237.82  6696.51  11466.87  40537.65
3  2023-05-29 03:00:00-05:00 2023-05-29 03:00:00-05:00 2023-05-29 04:00:00-05:00  11660.22   9939.95  6686.32  11227.54  39514.03
4  2023-05-29 04:00:00-05:00 2023-05-29 04:00:00-05:00 2023-05-29 05:00:00-05:00  11640.31   9836.80  6677.03  11158.10  39312.23
5  2023-05-29 05:00:00-05:00 2023-05-29 05:00:00-05:00 2023-05-29 06:00:00-05:00  11764.91   9968.13  6678.87  11141.91  39553.82
6  2023-05-29 06:00:00-05:00 2023-05-29 06:00:00-05:00 2023-05-29 07:00:00-05:00  11854.48  10083.56  6738.40  11070.26  39746.69
7  2023-05-29 07:00:00-05:00 2023-05-29 07:00:00-05:00 2023-05-29 08:00:00-05:00  12097.60  10317.04  6743.06  11191.20  40348.91
8  2023-05-29 08:00:00-05:00 2023-05-29 08:00:00-05:00 2023-05-29 09:00:00-05:00  13016.18  10789.71  6774.37  11764.20  42344.45
9  2023-05-29 09:00:00-05:00 2023-05-29 09:00:00-05:00 2023-05-29 10:00:00-05:00  14413.92  11712.27  6949.33  12597.65  45673.17
10 2023-05-29 10:00:00-05:00 2023-05-29 10:00:00-05:00 2023-05-29 11:00:00-05:00  15993.79  12683.08  7126.87  13448.59  49252.32
11 2023-05-29 11:00:00-05:00 2023-05-29 11:00:00-05:00 2023-05-29 12:00:00-05:00  17376.62  13648.03  7316.87  14172.42  52513.94
12 2023-05-29 12:00:00-05:00 2023-05-29 12:00:00-05:00 2023-05-29 13:00:00-05:00  18653.93  14462.30  7479.66  14862.50  55458.39
```

### Breaking Changes

- `iso.get_load("latest")` now returns a dataframe in the same format as `iso.get_load("today")` with as much data that can be fetched in one request to underlying endpoint

## v0.21.0 - May 22,2023

- Add initial support for EIA V2 API
- Date ranges can be provided as either separate start/end arguments or a tuple to date.

```python
# both do the same thing
iso.get_load(start="Jan 1, 2023", end="March 1, 2023")
iso.get_load(date=("Jan 1, 2023", "March 1, 2023"))
```

### CAISO

- Add support for querying larger set of CAISO Oasis Datasets with `caiso.get_oasis_dateset`
- add `CAISO.get_curtailed_non_operational_generator_report` to parse this [daily report](http://www.caiso.com/market/Pages/OutageManagement/CurtailedandNonOperationalGenerators.aspx)
- Support hourly start/end time for CAISO LMPs

### SPP

- Update SPP fuel mix source. Add helper function to parse historical fuel mix data back to 2011.
- Add `SPP.get_ver_curtailments` to return curtailment data for SPP
- Support self scheduled vs market breakdown in `SPP.get_fuel_mix` using `detailed=True` parameter

### ISONE

- Add ISONE BTM solar

```
>>> iso = gridstatus.ISONE()
>>> iso.get_btm_solar("today")
                         Time            Interval Start              Interval End  BTM Solar
0   2023-04-14 00:00:00-04:00 2023-04-14 00:00:00-04:00 2023-04-14 00:05:00-04:00      0.000
1   2023-04-14 00:05:00-04:00 2023-04-14 00:05:00-04:00 2023-04-14 00:10:00-04:00      0.000
2   2023-04-14 00:10:00-04:00 2023-04-14 00:10:00-04:00 2023-04-14 00:15:00-04:00      0.000
3   2023-04-14 00:15:00-04:00 2023-04-14 00:15:00-04:00 2023-04-14 00:20:00-04:00      0.000
4   2023-04-14 00:20:00-04:00 2023-04-14 00:20:00-04:00 2023-04-14 00:25:00-04:00      0.000
..                        ...                       ...                       ...        ...
164 2023-04-14 13:40:00-04:00 2023-04-14 13:40:00-04:00 2023-04-14 13:45:00-04:00   4356.833
165 2023-04-14 13:45:00-04:00 2023-04-14 13:45:00-04:00 2023-04-14 13:50:00-04:00   4328.750
166 2023-04-14 13:50:00-04:00 2023-04-14 13:50:00-04:00 2023-04-14 13:55:00-04:00   4300.667
167 2023-04-14 13:55:00-04:00 2023-04-14 13:55:00-04:00 2023-04-14 14:00:00-04:00   4272.583
168 2023-04-14 14:00:00-04:00 2023-04-14 14:00:00-04:00 2023-04-14 14:05:00-04:00   4244.500

[169 rows x 4 columns]
```

### ERCOT

- `Ercot.get_fuel_mix("latest")` now returns last two days of data.

## v0.20.0 - March 24, 2023

- Add `Interval Start` and `Interval End` time stamps to every applicable time series to avoid ambiguity. The `Time` column will be dropped in favor of just these two columns in next release

  ### Breaking Changes

  - Removed `FuelMix` class. `iso.get_fuel_mix(date="latest")` now returns a DataFrame with a single row to make API consistent with other ways of calling the method.

## v0.19.0 - Feb 19, 2023

- Updated ISONE Interconnection Queue to contain completed and withdrawn projects
- Add all areas to PJM get_load
- Add load over time visualization

## v0.18.0 - Jan 27, 2023

- Update CAISO LMP markets to support real time five minute
- Fix bug affecting NYISO interconnection queues

  ### Breaking Changes

  The following changes were made to CAISO Market:

  - `REAL_TIME_HOURLY` removed since this market incorrectly mapped to the HASP market
  - `REAL_TIME_5_MIN` added and maps to the RTD market
  - `REAL_TIME_15_MIN` and `DAY_AHEAD_HOURLY` unchanged

## v0.17.0 - Dec 30, 2022

- Add CAISO LMP Heat Map Example Notebook
- Add Settlement Point Prices for ERCOT
- SPP: Add today/latest LMP for Real Time 5 minute and Day Ahead Hourly (DAM)
- ERCOT load data is now returned with 5 minute frequency
- Add a guide on contributing to gridstatus

## v0.16.0 - Dec 15, 2022

- Ercot Fuel Mix Endpoint URL updated to include more fuel sources
- Ercot get_load supports more historical data

## v0.15.0 - Dec 2, 2022

- Add ability to get renewable curtailment data for CAISO
- Add Ancillary Service Methods for CAISO
- Add Ancillary Service Prices for ERCOT
- Add Ability to save intermediate results to disk when fetching data across multiple requests using `save_to` parameter

## v0.14.0 - Nov 8, 2022

- Add `get_capacity_prices` to NYISO
- Fix ISONE Daylight Savings Time handling

## v0.13.0 - Nov 2, 2022

- Add interconnection queue to data for SPP, NYISO, ERCOT, ISONE, PJM, MISO, and CAISO
- Add `get_generators` and `get_loads` to NYISO

## v0.12.0 - Oct 28, 2022

- Can now use `"today"` are value for `end` when querying date range

  ```python
  nyiso.get_fuel_mix(start="Jan 1, 2022", end="today")
  ```

### Breaking Changes

- Simplify method naming. This applies to all method. See below for example

#### New API

```python
nyiso.get_fuel_mix("latest")
nyiso.get_fuel_mix("today")
nyiso.get_fuel_mix("jan 1, 2022")
```

#### Old API

```python
nyiso = gridstatus.NYISO()
nyiso.get_latest_fuel_mix()
nyiso.get_fuel_mix_today()
nyiso.get_historical_fuel_mix("jan 1, 2022")
```

## v0.11.0 - Oct 26, 2022

- Renamed library to `gridstatus`
- New [Documentation](https://docs.gridstatus.io)!
- Add Examples Notebooks
- Renamed all demand methods to load

## v0.10.0 - Oct 24, 2022

- Support both Generator and Zone for NYISO LMPs
- Optimize NYISO Date Range Queries over Historical Data

## v0.9.0 - Oct 21, 2022

- Support querying by date range for CAISO, PJM, NYISO, and ISONE `get_historical_*` Methods
- Add gas prices to CAISO
- Add GHG allowance price to CAISO

## v0.8.0 - Oct 13, 2022

- PJM: add lmp prices for 3 markets: real time 5 minutes, real time hourly, day ahead hourly
- Add notes to Ercot status
- Add `.status_homepage` url to ISOs that report a status
- Add Ercot Historical RTM Settlement Point Prices (SPPs)
- Refactor storage API to support non-battery storage types

## v0.7.0 - Aug 23, 2022

- Added load forecasting to NYISO, PJM, CAISO, ISONE, Ercot, SPP, MISO
- Add battery charging and discharging to CAISO
- Removed yesterday methods. Use `get_historical_*()` instead
- Add get latest status to SPP

## v0.6.0 - Aug 17, 2022

- ISONE: add system status
- NYISO: add system status
- Improve LMP return format
- Bug fixes

## v0.5.0 - Aug 12, 2022

- CAISO: added LMP prices for 3 market: real time 15 minute (FMM), real time hours (HASP), day ahead hourly (DAM)
- NYISO: added LMP prices for 2 markets: real time 5 minute and day ahead 5 minute
- MISO: added LMP prices for 2 market: real time 5 minute and day head hourly
- ISONE: add lmp prices for 3 markets: real time 5 minutes, real time hourly, day ahead hourly
- Bug fixes

## v0.4.0 - Aug 4, 2022

- NYISO: added all demand, fuel mix, and supply methods
- PJM: add all demand methods for
- SPP: today and latest demand
- MISO: added get demand today and latest supply
- ISONE: now has complete coverage after adding all fuel mix and supply methods
- Ercot: added today and latest supply

## v0.3.0 - Aug 3, 2022

- complete coverage of all methods for CAISO
- partial coverage for ERCOT, ISONE, PJM
- initial coverage for NYISO, MISO, SPP

## v0.2.0 - July 29, 2022

- Added `isodata.list_isos` and `isodata.get_iso`

## v0.1.0 - July 28, 2022

- Added `get_fuel_mix()` to all 7 isos
- Library structure
