test_that("get_upbit_trades returns expected structure", {
  skip_if_offline()
  to   <- as.POSIXct(Sys.time(), tz = "Asia/Seoul")
  from <- to - 3600
  result <- get_upbit_trades("BTC-KRW", from = from, to = to)
  expect_s3_class(result, "data.frame")
  expect_named(result, c("time_kst", "trade_price", "volume", "ask_bid", "sequential_id"))
  expect_true(nrow(result) > 0)
  expect_s3_class(result$time_kst, "POSIXct")
  expect_type(result$trade_price, "double")
  expect_type(result$volume, "double")
  expect_true(all(result$ask_bid %in% c("ASK", "BID")))
})

test_that("get_upbit_trades returns data within range", {
  skip_if_offline()
  to   <- as.POSIXct(Sys.time(), tz = "Asia/Seoul")
  from <- to - 3600
  result <- get_upbit_trades("BTC-KRW", from = from, to = to)
  expect_true(all(result$time_kst >= from))
  expect_true(all(result$time_kst <= to))
})

test_that("get_upbit_trades is sorted by time_kst ascending", {
  skip_if_offline()
  to   <- as.POSIXct(Sys.time(), tz = "Asia/Seoul")
  from <- to - 3600
  result <- get_upbit_trades("BTC-KRW", from = from, to = to)
  expect_true(all(diff(as.numeric(result$time_kst)) >= 0))
})

test_that("get_upbit_trades has no duplicate sequential_id", {
  skip_if_offline()
  to   <- as.POSIXct(Sys.time(), tz = "Asia/Seoul")
  from <- to - 3600
  result <- get_upbit_trades("BTC-KRW", from = from, to = to)
  expect_equal(nrow(result), length(unique(result$sequential_id)))
})

test_that("get_upbit_trades crosses the UTC day boundary (KST 09:00)", {
  skip_if_offline()
  # Each daysAgo value is one UTC day and a cursor never pages past its start;
  # a range spanning KST 09:00 used to come back with only the post-09:00 half.
  nine <- as.POSIXct(paste(format(Sys.Date() - 1), "09:00:00"), tz = "Asia/Seoul")
  result <- get_upbit_trades("BTC-KRW", from = nine - 1800, to = nine + 1800)
  expect_true(any(result$time_kst < nine))
  expect_true(any(result$time_kst >= nine))
  expect_true(min(result$time_kst) < nine - 1500)
})

test_that("get_upbit_trades returns NULL for invalid market", {
  skip_if_offline()
  to   <- as.POSIXct(Sys.time(), tz = "Asia/Seoul")
  from <- to - 3600
  expect_message(result <- get_upbit_trades("INVALID-KRW", from = from, to = to), "업비트")
  expect_null(result)
})
