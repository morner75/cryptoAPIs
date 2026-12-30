#' @importFrom dplyr %>% bind_rows distinct arrange group_by summarise rename first last
NULL

# Internal helper: return df when market is NULL, otherwise lookup symbol ------

.pick_symbol <- function(df, market, exch_name) {
  if (is.null(market)) return(df)
  matched <- df$symbol[df$market == market]
  if (length(matched) == 0) {
    message(exch_name, ": market '", market, "' \uc5c6\uc74c")
    return(NULL)
  }
  matched[[1]]
}


# Internal helper: per-process trading-pair cache ------------------------------
#
# The pair lists used to be fetched once per process and kept forever. That is
# fine for a cron collector (a fresh process each run) but a long-lived Shiny
# app never sees a market listed after it started: Bithumb ZEST-KRW (listed
# 2026-10-12) stayed "not found" in ORBIT until the app was restarted.
#
# Rules:
# - a list older than `getOption("cryptoAPIs.pairs_ttl", 6h)` is fetched again;
# - a market missing from the list triggers one refetch, so a new listing is
#   visible at once;
# - a failed refetch keeps serving the previous list instead of returning NULL;
# - after any attempt (or a refetch that still misses) nothing is re-asked for
#   60 seconds, so a typo or an outage does not hit the API on every call.
#
# `fetch` returns a data.frame with a `market` column, or NULL on failure.

.pairs_retry_secs <- 60

# `exch` (e.g. "gopax") ties the cache to the exchange circuit breaker below:
# an empty or failed list counts as a failure, and while the exchange is open
# (down) the cached list is served without asking the API.
.cached_pairs <- function(cache, key, market, exch_name, fetch, exch = NULL) {
  ttl   <- getOption("cryptoAPIs.pairs_ttl", 6 * 3600)
  ent   <- if (exists(key, envir = cache, inherits = FALSE)) get(key, envir = cache) else NULL
  age   <- function(t) as.numeric(difftime(Sys.time(), t, units = "secs"))
  quiet <- (!is.null(ent) && age(ent$tried) < .pairs_retry_secs) ||
           (!is.null(exch) && .exch_down(exch))

  refresh <- function() {
    s0 <- if (!is.null(exch)) .exch_get(exch)
    df <- fetch()
    if (is.data.frame(df) && nrow(df) > 0) {
      ent <<- list(df = df, at = Sys.time(), tried = Sys.time())
    } else {
      # HTTP 200 with an empty list ("[]") is what GOPAX answered while its
      # system was down (2026-11), so an empty list is a failure, not "no pairs".
      # A transport/HTTP error was already counted by .api_get(). A 200 was
      # counted as a success (count reset) \u2014 undo that and count the failure,
      # so repeated empty lists accumulate and trip the breaker.
      if (!is.null(exch) && .exch_get(exch)$fails <= s0$fails) {
        assign(exch, s0, envir = .exch_state)
        .exch_fail(exch, "\uc885\ubaa9 \ubaa9\ub85d \uc5c6\uc74c")
      }
      if (!is.null(ent)) {
        ent$tried <<- Sys.time()
        message(exch_name, ": \uc885\ubaa9 \ubaa9\ub85d \uac31\uc2e0 \uc2e4\ud328 \u2014 \uc774\uc804 \ubaa9\ub85d \uc0ac\uc6a9")
      }
    }
    if (!is.null(ent)) assign(key, ent, envir = cache)
  }

  if (is.null(ent) && quiet) return(NULL)   # down and nothing cached

  if (is.null(ent) || (age(ent$at) > ttl && !quiet)) refresh()
  else if (!is.null(market) && !(market %in% ent$df$market) && !quiet) refresh()

  if (is.null(ent)) return(NULL)
  .pick_symbol(ent$df, market, exch_name)
}


# Internal helper: per-exchange circuit breaker --------------------------------
#
# When an exchange goes down (GOPAX, 2026-11: trading-pairs answered "[]" and
# every candle request 404'd) each caller used to keep hitting it market by
# market. A cron collector then spends its budget on timeouts, and the
# long-lived ORBIT Shiny process, which is single-threaded and polls 30
# markets per session per minute, stops answering HTTP altogether while it
# waits on the dead exchange.
#
# Rules (per process, per exchange):
# - every request goes through `.api_get()`; a 2xx answer closes the breaker
#   and resets the failure count; 429 (rate limit) is neutral;
# - a transport error (timeout, DNS, refused) or any other status is a failure;
# - after `getOption("cryptoAPIs.breaker_threshold", 5)` consecutive failures
#   the breaker opens: for `getOption("cryptoAPIs.breaker_cooldown", 300)`
#   seconds the exported functions return NULL at once without a request;
# - after the cooldown one request is let through; if it fails the breaker
#   reopens straight away (the count is not reset until a success).
# A single delisted market (one 404 among successes) never trips it.
# `exchange_status()` reports the state.

.exch_state <- new.env(parent = emptyenv())

.exch_labels <- c(
  upbit    = "업비트", bithumb = "빗썸",
  gopax    = "고팍스", coinone = "코인원",
  korbit   = "코빗",       binance = "바이낸스",
  coinbase = "코인베이스", okx = "OKX"
)

.exch_get <- function(exch) {
  if (exists(exch, envir = .exch_state, inherits = FALSE)) get(exch, envir = .exch_state)
  else list(fails = 0L, down_until = NULL, last_error = NA_character_,
            last_ok = NULL, last_fail = NULL)
}

.exch_down <- function(exch) {
  s <- .exch_get(exch)
  !is.null(s$down_until) && Sys.time() < s$down_until
}

.exch_ok <- function(exch) {
  s <- .exch_get(exch)
  if (!is.null(s$down_until))
    message(.exch_labels[[exch]], ": API 응답 복구 — 호출 재개")
  s$fails <- 0L; s$down_until <- NULL; s$last_ok <- Sys.time()
  assign(exch, s, envir = .exch_state)
  invisible(NULL)
}

.exch_fail <- function(exch, reason) {
  s <- .exch_get(exch)
  s$fails      <- s$fails + 1L
  s$last_error <- reason
  s$last_fail  <- Sys.time()
  threshold <- getOption("cryptoAPIs.breaker_threshold", 5)
  if (s$fails >= threshold) {
    cooldown     <- getOption("cryptoAPIs.breaker_cooldown", 300)
    s$down_until <- Sys.time() + cooldown
    message(.exch_labels[[exch]], ": 연속 ", s$fails, "회 실패 (", reason,
            ") — ", cooldown, "초간 호출 중단")
  }
  assign(exch, s, envir = .exch_state)
  invisible(NULL)
}

# Drop-in for httr::GET used by every exchange module. A default timeout comes
# first so a caller's own timeout() still wins; requests without one (the pair
# lists) could otherwise hang the caller indefinitely.
.api_get <- function(exch, url, ...) {
  if (.exch_down(exch))
    stop(.exch_labels[[exch]], " API 일시 중단 상태", call. = FALSE)
  res <- tryCatch(
    httr::GET(url, httr::timeout(getOption("cryptoAPIs.timeout", 15)), ...),
    error = function(e) { .exch_fail(exch, conditionMessage(e)); stop(e) }
  )
  code <- httr::status_code(res)
  if (code >= 200 && code < 300) .exch_ok(exch)
  else if (code != 429)          .exch_fail(exch, paste0("HTTP ", code))
  res
}


#' Report the per-exchange API circuit-breaker state
#'
#' @description
#' Every request to an exchange passes through a per-process circuit breaker.
#' After `getOption("cryptoAPIs.breaker_threshold", 5)` consecutive failures
#' (timeouts, HTTP errors, an empty trading-pair list) the exchange is treated
#' as down for `getOption("cryptoAPIs.breaker_cooldown", 300)` seconds, during
#' which every `fetch_*()` / `get_*()` for it returns `NULL` immediately.
#'
#' @param exchange Character vector of exchange ids (default: all eight).
#'
#' @return A data.frame with columns `exchange`, `down` (logical),
#'   `down_until`, `consecutive_fails`, `last_error`, `last_ok`.
#'
#' @examples
#' exchange_status()
#' exchange_status("gopax")
#'
#' @export
exchange_status <- function(exchange = names(.exch_labels)) {
  rows <- lapply(exchange, function(e) {
    s <- .exch_get(e)
    data.frame(
      exchange          = e,
      down              = .exch_down(e),
      down_until        = if (is.null(s$down_until)) as.POSIXct(NA) else s$down_until,
      consecutive_fails = s$fails,
      last_error        = s$last_error,
      last_ok           = if (is.null(s$last_ok)) as.POSIXct(NA) else s$last_ok,
      stringsAsFactors  = FALSE
    )
  })
  do.call(rbind, rows)
}


# Internal helper: render a large whole number for a URL query string ----------
#
# Trade ids and epoch timestamps are large integers held as doubles. paste0()
# converts a double with as.character(), which picks whichever of fixed or
# scientific notation is *shorter*. Upbit's sequential_id is epoch_ms * 1e4, so
# it always ends in four zeros; whenever the page's minimum id ends in six or
# more zeros the shorter form wins and the cursor goes out as "1.7836e+16".
# Upbit then answers 400 ("Type mismatch error") and the pagination loop breaks
# silently, truncating the crawl at a random depth. Epoch millisecond bounds
# (Binance startTime/endTime, OKX after, GOPAX start/end) hit the same trap once
# they carry seven or fewer significant digits, which is exactly what a
# round-numbered `from`/`to` or a snapped candle boundary produces.
#
# sprintf("%.0f", x) is always fixed notation, so the value survives the round
# trip. (These are multiples of 1e4 / 1e3 and stay exactly representable as
# doubles even past 2^53, where the spacing is 4 \u2014 so no precision is lost.)

.fmt_id <- function(x) sprintf("%.0f", x)


#' Merge multiple OHLCV datasets
#'
#' @description
#' Reads several saved OHLCV list objects (`.rds` files produced by the
#' `fetch_*_range()` family) and combines them per exchange and per market,
#' removing duplicate rows by `time_kst`.
#'
#' @param ... Character vector(s) of file paths to `.rds` files. Each file
#'   must contain a named list of the form
#'   `list(exchange = list(market = data.frame(...)))`.
#'
#' @return A nested list with the same structure:
#'   `list(exchange -> list(market -> tibble))`. Rows are sorted by
#'   `time_kst` with duplicates removed.
#'
#' @examples
#' \dontrun{
#' merged <- merge_ohlc_datasets("data_2024_01.rds", "data_2024_02.rds")
#' merged$binance$`BTC-USDT`
#' }
#'
#' @importFrom dplyr bind_rows distinct arrange
#' @export
merge_ohlc_datasets <- function(...) {
  files    <- c(...)
  datasets <- lapply(files, readRDS)

  exchanges <- unique(unlist(lapply(datasets, names)))

  result <- lapply(setNames(exchanges, exchanges), function(exch) {
    exch_lists <- lapply(datasets, function(d) d[[exch]])
    exch_lists <- Filter(Negate(is.null), exch_lists)

    if (length(exch_lists) == 0) return(list())

    markets <- unique(unlist(lapply(exch_lists, names)))

    lapply(setNames(markets, markets), function(mkt) {
      dfs <- lapply(exch_lists, function(el) el[[mkt]])
      dfs <- Filter(Negate(is.null), dfs)
      if (length(dfs) == 0) return(NULL)
      bind_rows(dfs) %>%
        distinct(time_kst, .keep_all = TRUE) %>%
        arrange(time_kst)
    })
  })

  result
}

#' Merge multiple trade tick datasets
#'
#' @description
#' Reads several saved trade tick list objects (`.rds` files produced by the
#' `get_*_trades()` family) and combines them per exchange and per market,
#' removing fully duplicate rows (all columns identical).
#'
#' Unlike [merge_ohlc_datasets()] which deduplicates by `time_kst` alone,
#' this function uses full-row deduplication because multiple trades can share
#' the same timestamp.
#'
#' @param ... Character vector(s) of file paths to `.rds` files. Each file
#'   must contain a named list of the form
#'   `list(exchange = list(market = data.frame(...)))`.
#'
#' @return A nested list with the same structure:
#'   `list(exchange -> list(market -> data.frame))`. Fully duplicate rows are
#'   removed and rows are sorted by `time_kst`.
#'
#' @examples
#' \dontrun{
#' merged <- merge_trades_datasets("trades_2024_01.rds", "trades_2024_02.rds")
#' merged$binance$`BTC-USDT`
#' }
#'
#' @importFrom dplyr bind_rows distinct arrange
#' @export
merge_trades_datasets <- function(...) {
  files    <- c(...)
  datasets <- lapply(files, readRDS)

  exchanges <- unique(unlist(lapply(datasets, names)))

  result <- lapply(setNames(exchanges, exchanges), function(exch) {
    exch_lists <- lapply(datasets, function(d) d[[exch]])
    exch_lists <- Filter(Negate(is.null), exch_lists)

    if (length(exch_lists) == 0) return(list())

    markets <- unique(unlist(lapply(exch_lists, names)))

    lapply(setNames(markets, markets), function(mkt) {
      dfs <- lapply(exch_lists, function(el) el[[mkt]])
      dfs <- Filter(Negate(is.null), dfs)
      if (length(dfs) == 0) return(NULL)
      bind_rows(dfs) %>%
        distinct() %>%
        arrange(time_kst)
    })
  })

  result
}


#' Convert OHLCV to a coarser time unit
#'
#' @description
#' Aggregates a 1-minute (or other interval) OHLCV data.frame into a coarser
#' time unit. The input interval is detected automatically from the minimum
#' time gap in the data; requesting a unit shorter than that interval raises
#' an error.
#'
#' @param .data A data.frame with columns `time_kst` (POSIXct, Asia/Seoul),
#'   `opening_price`, `high_price`, `low_price`, `trade_price`, `volume`
#'   (as returned by `fetch_*()` / `fetch_*_range()`).
#' @param unit Target time unit. One of `"5 min"`, `"10 min"`, `"15 min"`,
#'   `"30 min"`, `"1 hour"`, `"4 hour"`, `"1 day"`.
#'
#' @return A data.frame with the same six columns aggregated to `unit`.
#'   Each row is one completed candle: open = first trade price, high = max,
#'   low = min, close (`trade_price`) = last trade price, volume = sum.
#'
#' @examples
#' \dontrun{
#' ohlcv_1m <- readRDS("tmp/ohlcv_1m.rds")
#' convert_ohlcv(ohlcv_1m, unit = "5 min")
#' convert_ohlcv(ohlcv_1m, unit = "1 hour")
#' convert_ohlcv(ohlcv_1m, unit = "1 day")
#' }
#'
#' @importFrom dplyr arrange group_by summarise rename first last
#' @export
convert_ohlcv <- function(.data,
                          unit = c("5 min", "10 min", "15 min",
                                   "30 min", "1 hour", "4 hour", "1 day")) {
  unit <- match.arg(unit)

  unit_mins <- switch(unit,
    "5 min"  =    5,
    "10 min" =   10,
    "15 min" =   15,
    "30 min" =   30,
    "1 hour" =   60,
    "4 hour" =  240,
    "1 day"  = 1440
  )

  # Detect input interval from the minimum non-zero time gap
  times     <- sort(.data$time_kst)
  if (length(times) < 2)
    stop("\ub370\uc774\ud130\uac00 \ub108\ubb34 \uc801\uc2b5\ub2c8\ub2e4 (\ucd5c\uc18c 2\ud589 \ud544\uc694).")
  diffs_min <- as.numeric(diff(times), units = "mins")
  input_mins <- min(diffs_min[diffs_min > 0])

  if (unit_mins < input_mins)
    stop("\uc785\ub825 ohlcv \ubcf4\ub2e4 \uc8fc\uae30\uac00 \uc9e7\uc740 ohlcv\ub294 \uc0dd\uc131\ud560 \uc218 \uc5c6\uc2b5\ub2c8\ub2e4.")

  # Floor each timestamp to the target unit boundary
  unit_secs <- unit_mins * 60L
  floored   <- as.POSIXct(
    floor(as.numeric(.data$time_kst) / unit_secs) * unit_secs,
    origin = "1970-01-01", tz = "Asia/Seoul"
  )

  .data$time_group <- floored

  .data %>%
    arrange(time_kst) %>%
    group_by(time_group) %>%
    summarise(
      opening_price = dplyr::first(opening_price),
      high_price    = max(high_price),
      low_price     = min(low_price),
      trade_price   = dplyr::last(trade_price),
      volume        = sum(volume),
      .groups = "drop"
    ) %>%
    dplyr::rename(time_kst = time_group) %>%
    arrange(time_kst)
}
