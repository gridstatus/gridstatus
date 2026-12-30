import contextvars
import functools
import pprint
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, ParamSpec, TypeVar, cast

import pandas as pd
import requests
import tqdm

from gridstatus import utils
from gridstatus.base import Markets

P = ParamSpec("P")
T = TypeVar("T")

# The session of the date range that is running in this thread
_date_range_thread = threading.local()


def get_in_date_range(url: str, **kwargs: Any) -> requests.Response:
    """``requests.get`` for a method that a date range calls once per chunk.

    A range keeps its connection open between requests, and with ``max_workers``
    each worker thread keeps its own. Opening a connection takes about as long as
    downloading a small file.
    """
    session = getattr(_date_range_thread, "session", None)
    if session is None:
        return requests.get(url, **kwargs)
    return session.get(url, **kwargs)


def _get_args_dict(
    fn: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> dict[str, Any]:
    args_names = fn.__code__.co_varnames[: fn.__code__.co_argcount]
    return {**dict(zip(args_names, args)), **kwargs}


# make custom function rather than using pd.date_range
# due to handling of localized timezones
def date_range_maker(
    start: pd.Timestamp,
    end: pd.Timestamp,
    freq: str | pd.DateOffset,
    inclusive: str = "neither",
) -> list[pd.Timestamp]:
    """Generate a date range based on start and end dates and a frequency."""
    # implement other behavior
    # if/when needed
    assert inclusive == "neither"

    if isinstance(freq, str):
        freq = pd.tseries.frequencies.to_offset(freq)

    # A frequency of whole days, such as "31D", adds 24 hours per day. Across a clock
    # change that moves every later chunk off its local time of day by an hour, and
    # sources that only accept whole days then reject those chunks. Step by calendar
    # days so that every chunk starts at the same local time as the range.
    if isinstance(freq, pd.offsets.Day):
        return _calendar_day_range(start, end, days=freq.n)

    # Generate the date range
    current_date = start + freq

    dates = []
    while current_date < end:
        dates.append(current_date)
        current_date += freq

    return dates


def _calendar_day_range(
    start: pd.Timestamp,
    end: pd.Timestamp,
    days: int,
) -> list[pd.Timestamp]:
    """Timestamps between start and end, every given number of calendar days after
    start and at the local time of day of start."""
    dates = []
    step = 1
    while True:
        local_time = start.tz_localize(None) + pd.Timedelta(days=days * step)
        # A local time skipped by a clock change moves to the first time after it,
        # and a repeated local time uses its first occurrence
        current_date = local_time.tz_localize(
            start.tz,
            nonexistent="shift_forward",
            ambiguous=True,
        )
        if current_date >= end:
            return dates
        dates.append(current_date)
        step += 1


# TODO(kladar): Add support for date or start to be in args OR kwargs dict as well, since some APIs have
# current or latest endpoints that are automatically handled. Currently cannot refactor this confidently
# without improved testing since it touches many methods
class support_date_range:
    """Decorator that enables automatic date range splitting and iteration.

    This decorator automatically splits large date ranges into smaller chunks based on
    the specified frequency, calls the decorated function for each chunk, and combines
    the results.

    Args:
        frequency: Maximum frequency for splitting date ranges. Common values are
            "DAY_START" (split by day), "HOUR_START" (split by hour),
            "5_MIN" (split by 5 minute intervals), "MONTH_START" (split by month),
            "YEAR_START" (split by year), or None (no splitting, pass date range as-is).
        update_dates: Optional callback to customize date range splitting logic.
        return_raw: If True, return list of results instead of concatenating.
        default_error: Error mode when the caller does not specify one.
        allow_max_workers: If True, the decorated function accepts ``max_workers``.
            Only for sources that serve one file per chunk and do not rate limit
            requests that overlap.

    The decorated functions also accept these keyword arguments:

        - **error** (str): Error handling mode. Default is "ignore" which prints
          errors and continues. Use "raise" to raise errors immediately.
        - **max_workers** (int): Only with ``allow_max_workers``. How many chunks of
          the date range to request at the same time. Default is 1, which requests
          them one after another. Other functions raise ``TypeError`` for it.
        - **start**: Alternative parameter name for 'date' (automatically converted).

    Example::

        @support_date_range(frequency="DAY_START", allow_max_workers=True)
        def get_data(self, date, end=None, verbose=False):
            # Function is called once per day in the range
            return fetch_data_for_date(date)

        # Usage:
        df = iso.get_data(date="2024-01-01", end="2024-01-10", error="raise")
        # Calls get_data for each day and concatenates results

        df = iso.get_data(date="2024-01-01", end="2024-03-01", max_workers=8)
        # Requests eight days at a time and returns them in date order

    """

    def __init__(
        self,
        frequency: str | Callable[[dict[str, Any]], str] | None,
        update_dates: (
            Callable[
                [list[pd.Timestamp | None], dict[str, Any]],
                list[pd.Timestamp | None],
            ]
            | None
        ) = None,
        return_raw: bool = False,
        default_error: str = "ignore",
        allow_max_workers: bool = False,
    ) -> None:
        self.allow_max_workers = allow_max_workers
        self.frequency = frequency
        self.update_dates = update_dates
        self.return_raw = return_raw
        self.default_error = default_error

    def __call__(self, f: Callable[P, T]) -> Callable[P, T]:
        # Use a loosely-typed reference for internal dynamic argument manipulation
        inner_f: Callable[..., Any] = f

        @functools.wraps(f)
        def wrapped_f(*args: Any, **kwargs: Any) -> Any:
            args_dict = _get_args_dict(inner_f, args, kwargs)

            # delete end if None to avoid attribute error
            if "end" in args_dict and not args_dict["end"]:
                del args_dict["end"]

            error = self.default_error
            errors = []
            if "error" in args_dict:
                error = args_dict.pop("error")

            if "max_workers" in args_dict and not self.allow_max_workers:
                raise TypeError(
                    f"{f.__qualname__}() does not accept max_workers",
                )
            max_workers = args_dict.pop("max_workers", 1)

            # if date is a tuple, then change to start and end
            if "date" in args_dict and isinstance(args_dict["date"], tuple):
                args_dict["start"] = args_dict["date"][0]
                args_dict["end"] = args_dict["date"][1]
                del args_dict["date"]

            if "date" in args_dict and "start" in args_dict:
                raise ValueError(
                    f"Cannot supply both 'date' and 'start' to function {f}",
                )

            if "date" not in args_dict and "start" not in args_dict:
                raise ValueError(
                    f"Must supply either 'date' or 'start' to function {f}",
                )

            if "start" in args_dict:
                args_dict["date"] = args_dict["start"]
                del args_dict["start"]

            if args_dict["date"] == "latest":
                kwargs.pop("max_workers", None)
                return inner_f(*args, **kwargs)

            default_timezone = args_dict["self"].default_timezone

            # For today with sub daily data, create a range that spans the day
            if (
                self.frequency in ["HOUR_START", "5_MIN"]
                and args_dict.get("date") == "today"
            ):
                args_dict["date"] = pd.Timestamp.now(tz=default_timezone).floor("D")
                # A calendar day, so DST days span 23 or 25 hours.
                args_dict["end"] = args_dict["date"] + pd.DateOffset(days=1)

            args_dict["date"] = utils._handle_date(
                args_dict["date"],
                default_timezone,
            )

            # no date range handling required
            if "end" not in args_dict:
                df = inner_f(**args_dict)
                return df

            if (
                isinstance(args_dict["end"], str)
                and args_dict["end"].lower() == "today"
            ):
                # add one day since end is exclusive
                args_dict["end"] = pd.Timestamp.now(
                    tz=default_timezone,
                ).date() + pd.DateOffset(days=1)

            args_dict["end"] = utils._handle_date(
                args_dict["end"],
                default_timezone,
            )

            assert args_dict["end"] > args_dict["date"], (
                "End date {} must be after start date {}".format(
                    args_dict["end"],
                    args_dict["date"],
                )
            )

            # if frequency is callable, then use it to get the frequency
            frequency: Any = self.frequency
            if callable(frequency):
                frequency = frequency(args_dict)

            if frequency is None:
                dates = [args_dict["date"], args_dict["end"]]
            else:
                # Note: this may create a split that will end up
                # being unnecessary after running update dates below.
                # that is because after adding new dates, it's possible that two
                # ranges could be added.
                # Unnecessary optimization right now to include
                # logic to handle this
                # if certain frequency, we need to handle first interval
                # specially so pd.date_range works
                if frequency == "DAY_START":
                    frequency = DayBeginOffset()

                elif frequency == "MONTH_START":
                    frequency = MonthBeginOffset()

                elif frequency == "HOUR_START":
                    frequency = HourBeginOffset()

                elif frequency == "5_MIN":
                    frequency = FiveMinOffset()

                elif frequency == "YEAR_START":
                    frequency = YearBeginOffset()

                dates = date_range_maker(
                    args_dict["date"],
                    args_dict["end"],
                    freq=frequency,
                    inclusive="neither",
                )
                dates = [args_dict["date"]] + dates + [args_dict["end"]]

            # make sure everything is in default timezone
            # of the ISO
            dates = [utils._handle_date(d, default_timezone) for d in dates]

            # sometime api have restrictions/optimizations based on date ranges
            # update_dates allows for the caller to insert this logic
            if self.update_dates is not None:
                dates = self.update_dates(dates, args_dict)

            start_date = dates[0]

            # remove end date and add back later if needed
            del args_dict["end"]

            # The arguments of each chunk of the range, in date order
            chunks = []
            for end_date in dates[1:]:
                # if we come across None, it means we should reset
                if end_date is None:
                    start_date = None
                    continue

                # if start_date is None, we just reset and end is actually the start
                if start_date is None:
                    start_date = end_date
                    continue

                args_dict["date"] = start_date

                # no need for end if we are querying for just 1 day
                if frequency != "1D" and not isinstance(frequency, DayBeginOffset):
                    args_dict["end"] = end_date

                chunks.append(args_dict.copy())
                start_date = end_date

            with tqdm.tqdm(disable=len(chunks) <= 1, total=len(chunks)) as pbar:

                def get_chunk(chunk: dict[str, Any]) -> Any:
                    try:
                        df = inner_f(**chunk)
                    except Exception as e:
                        if error == "raise":
                            raise
                        elif error == "ignore":
                            df = None
                            errors.append(chunk)
                            print(f"Error: {e}")
                            print(f"Args: {chunk}\n")
                        else:
                            raise ValueError(
                                f"Invalid value for error: {error}",
                            )

                    pbar.update(1)
                    return df

                if max_workers > 1 and len(chunks) > 1:
                    # Each chunk runs in a copy of the caller's context, so settings
                    # held in context variables reach the worker threads
                    sessions = []

                    def open_session() -> None:
                        _date_range_thread.session = requests.Session()
                        sessions.append(_date_range_thread.session)

                    executor = ThreadPoolExecutor(
                        max_workers=max_workers,
                        initializer=open_session,
                    )
                    try:
                        chunk_numbers = {
                            executor.submit(
                                contextvars.copy_context().run,
                                get_chunk,
                                chunk,
                            ): number
                            for number, chunk in enumerate(chunks)
                        }
                        # Chunks are read as they finish, so that an error stops the
                        # range at once, and are put back in date order
                        results = [None] * len(chunks)
                        for future in as_completed(chunk_numbers):
                            results[chunk_numbers[future]] = future.result()
                    finally:
                        # After an error, chunks that have not started are dropped
                        executor.shutdown(cancel_futures=True)
                        for session in sessions:
                            session.close()
                elif getattr(_date_range_thread, "session", None) is not None:
                    # Inside another range, which already keeps a connection open
                    results = [get_chunk(chunk) for chunk in chunks]
                else:
                    with requests.Session() as session:
                        _date_range_thread.session = session
                        try:
                            results = [get_chunk(chunk) for chunk in chunks]
                        finally:
                            _date_range_thread.session = None

            all_df = [df for df in results if df is not None]

            if errors:
                print("Errors that occurred while getting data:")
                pprint.pprint(errors)

            if self.return_raw:
                return all_df

            # if first item is a dict, then we need to concat by key
            if all_df and isinstance(all_df[0], dict):
                df = {}
                for d in all_df:
                    for k, v in d.items():
                        if k not in df:
                            df[k] = []
                        df[k].append(v)
                for k, v in df.items():
                    df[k] = pd.concat(v).reset_index(drop=True)
            else:
                df = pd.concat(all_df).reset_index(drop=True)

            return df

        wrapped_f.accepts_max_workers = self.allow_max_workers  # type: ignore[attr-defined]
        return cast(Callable[P, T], wrapped_f)


def _get_pjm_archive_date(market: str | Markets) -> pd.Timestamp:
    import gridstatus

    market = Markets(market)
    tz = gridstatus.PJM.default_timezone  # type: ignore[has-type]
    if market == Markets.REAL_TIME_5_MIN:
        archive_date = pd.Timestamp.now(
            tz=tz,
        ) - pd.Timedelta(days=186)
    elif market == Markets.REAL_TIME_HOURLY or market == Markets.DAY_AHEAD_HOURLY:
        archive_date = pd.Timestamp.now(
            tz=tz,
        ) - pd.Timedelta(days=731)

    return archive_date.replace(hour=0, minute=0, second=0, microsecond=0)


# todo convert to custom PJMDateOffset class
def pjm_update_dates(
    dates: list[pd.Timestamp | None],
    args_dict: dict[str, Any],
) -> list[pd.Timestamp | None]:
    """PJM has a weird API. This method updates the date range list to account
    for the following restrictions:

     - date ranges cannot span year boundaries
     - date ranges cannot span archive / standard boundaries
     - date range is inclusive of start and end dates
    """

    archive_date = _get_pjm_archive_date(args_dict["market"])

    new_dates: list[pd.Timestamp | None] = []

    for i, date in enumerate(dates):
        # stop if last date
        if i + 1 == len(dates):
            # add last date if new range has started
            if new_dates[-1] is not None:
                new_dates.append(date)

            break

        new_dates.append(date)

        # restriction 1: year boundary
        next_date = dates[i + 1]
        if date is not None and next_date is not None:
            for year in range(date.year, next_date.year):
                current_year_end = pd.Timestamp(
                    year=year,
                    month=12,
                    day=31,
                    hour=23,
                    minute=59,
                    tz=args_dict["self"].default_timezone,
                )
                new_dates.append(current_year_end)
                next_year_start = pd.Timestamp(
                    year=year + 1,
                    month=1,
                    day=1,
                    hour=0,
                    minute=0,
                    tz=args_dict["self"].default_timezone,
                )

                new_dates.append(None)  # signal to skip to next date

                # dont need another range if the range ends at the start of the next year
                if next_year_start != next_date:
                    new_dates.append(next_year_start)

    # remove trailing None
    if new_dates[-1] is None:
        new_dates = new_dates[:-1]

    # restriction 2: archive / standard boundary
    for i, date in enumerate(new_dates[:-1]):
        next_date = new_dates[i + 1]
        # check if archive date is between date and next_date
        if None not in [date, next_date] and date < archive_date < next_date:
            day_before_archive = archive_date - pd.Timedelta(days=1)
            add_before = pd.Timestamp(
                year=day_before_archive.year,
                month=day_before_archive.month,
                day=day_before_archive.day,
                hour=23,
                minute=59,
                tz=args_dict["self"].default_timezone,
            )

            new_dates = (
                new_dates[: i + 1]
                + [
                    add_before,
                    None,
                    archive_date,
                ]
                + new_dates[i + 1 :]
            )

    return new_dates


# custom offset that I dont believe exists in pandas
class DayBeginOffset:
    def __ladd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return other.normalize() + pd.DateOffset(days=1)

    def __radd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return self.__ladd__(other)


class MonthBeginOffset:
    def __ladd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return other.normalize() + pd.offsets.MonthBegin(1)

    def __radd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return self.__ladd__(other)


class FiveMinOffset:
    def __ladd__(self, other: pd.Timestamp) -> pd.Timestamp:
        # Store the original timezone
        original_tz = other.tz

        # Convert to UTC to avoid DST issues
        other_utc = other.tz_convert("UTC")

        # Round up to the next 5 min interval
        # Add 1 microsecond to ensure we make it to the
        # next interval when already on a 5 min interval
        rounded_utc = (other_utc + pd.Timedelta(microseconds=1)).ceil("5min")

        # Convert back to the original timezone
        s = rounded_utc.tz_convert(original_tz)

        return s

    def __radd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return self.__ladd__(other)


class HourBeginOffset:
    def __ladd__(self, other: pd.Timestamp) -> pd.Timestamp:
        # Store the original timezone
        original_tz = other.tz

        # Convert to UTC to avoid DST issues
        other_utc = other.tz_convert("UTC")

        # Round up to the next hour
        # Add 1 microsecond to ensure we make it to the
        # next interval when already on a 5 min interval
        rounded_utc = (other_utc + pd.Timedelta(microseconds=1)).ceil("h")

        # Convert back to the original timezone
        s = rounded_utc.tz_convert(original_tz)

        return s

    def __radd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return self.__ladd__(other)


class YearBeginOffset:
    def __ladd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return other.normalize() + pd.offsets.YearBegin(1)

    def __radd__(self, other: pd.Timestamp) -> pd.Timestamp:
        return self.__ladd__(other)
