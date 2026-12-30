# Per-exchange circuit breaker (.api_get / .exch_*) — offline.
# A closed local port stands in for a dead exchange (connection refused).

dead_url <- "http://127.0.0.1:9/"

reset_breaker <- function() rm(list = ls(.exch_state), envir = .exch_state)

test_that("consecutive failures open the breaker and fetchers return NULL at once", {
  reset_breaker(); withr::local_options(cryptoAPIs.breaker_threshold = 3,
                                        cryptoAPIs.breaker_cooldown = 300)
  for (i in 1:2) expect_error(suppressMessages(.api_get("gopax", dead_url)))
  expect_false(.exch_down("gopax"))
  expect_message(expect_error(.api_get("gopax", dead_url)), "300")
  expect_true(.exch_down("gopax"))
  expect_true(exchange_status("gopax")$down)
  # open: no request is made, exported fetcher returns NULL immediately
  t0 <- Sys.time()
  expect_null(fetch_gopax("BTC-KRW"))
  expect_lt(as.numeric(difftime(Sys.time(), t0, units = "secs")), 0.5)
  expect_error(.api_get("gopax", dead_url), "중단")
  # other exchanges are unaffected
  expect_false(.exch_down("upbit"))
})

test_that("a success resets the count; a single failure between successes never trips", {
  reset_breaker(); withr::local_options(cryptoAPIs.breaker_threshold = 2)
  .exch_fail("korbit", "HTTP 404"); .exch_ok("korbit")
  .exch_fail("korbit", "HTTP 404"); .exch_ok("korbit")
  expect_false(.exch_down("korbit"))
  expect_equal(exchange_status("korbit")$consecutive_fails, 0L)
})

test_that("after the cooldown one failure reopens the breaker straight away", {
  reset_breaker(); withr::local_options(cryptoAPIs.breaker_threshold = 2,
                                        cryptoAPIs.breaker_cooldown = 0)
  suppressMessages({ .exch_fail("coinone", "x"); .exch_fail("coinone", "x") })
  expect_false(.exch_down("coinone"))             # cooldown 0 -> half-open
  withr::local_options(cryptoAPIs.breaker_cooldown = 300)
  expect_message(.exch_fail("coinone", "x"), "중단")
  expect_true(.exch_down("coinone"))
  expect_message(.exch_ok("coinone"), "복구")
  expect_false(.exch_down("coinone"))
})

test_that("an empty pair list counts as a failure; while down the cache is served", {
  reset_breaker(); withr::local_options(cryptoAPIs.breaker_threshold = 2)
  cache <- new.env()
  lst   <- data.frame(market = "A-KRW", symbol = "A_KRW")
  n <- 0; empty <- FALSE
  fetch <- function() { n <<- n + 1; if (empty) NULL else lst }
  expect_equal(.cached_pairs(cache, "p", "A-KRW", "x", fetch, exch = "gopax"), "A_KRW")
  empty <- TRUE
  ent <- get("p", envir = cache); ent$tried <- Sys.time() - 120; assign("p", ent, envir = cache)
  suppressMessages(.cached_pairs(cache, "p", "B-KRW", "x", fetch, exch = "gopax"))  # miss -> refetch -> empty
  expect_equal(exchange_status("gopax")$consecutive_fails, 1L)
  .exch_fail("gopax", "HTTP 404") |> suppressMessages()
  expect_true(.exch_down("gopax"))
  n0 <- n
  expect_equal(.cached_pairs(cache, "p", "A-KRW", "x", fetch, exch = "gopax"), "A_KRW")
  expect_equal(n, n0)                                  # no fetch while down
  expect_null(.cached_pairs(new.env(), "p", "A-KRW", "x", fetch, exch = "gopax"))
})

reset_breaker()

test_that("repeated empty lists answered with HTTP 200 still trip the breaker", {
  reset_breaker(); withr::local_options(cryptoAPIs.breaker_threshold = 3)
  fetch <- function() { .exch_ok("gopax"); list() }   # what .api_get() does on a 200 "[]"
  for (i in 1:3) suppressMessages(.cached_pairs(new.env(), "p", "A-KRW", "x", fetch, exch = "gopax"))
  expect_true(.exch_down("gopax"))
})

reset_breaker()
