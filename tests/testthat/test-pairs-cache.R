# .cached_pairs() — offline; a counting fake stands in for the HTTP fetch.

new_fake <- function(df) {
  st <- new.env(); st$n <- 0; st$up <- TRUE; st$df <- df
  st$fetch <- function() { st$n <- st$n + 1; if (st$up) st$df else NULL }
  st
}
lst <- data.frame(market = c("A-KRW", "B-KRW"), symbol = c("KRW-A", "KRW-B"))

test_that("pair list is fetched once and then served from cache", {
  f <- new_fake(lst); C <- new.env(parent = emptyenv())
  expect_equal(cryptoAPIs:::.cached_pairs(C, "pairs", NULL, "T", f$fetch)$market, lst$market)
  expect_equal(cryptoAPIs:::.cached_pairs(C, "pairs", "A-KRW", "T", f$fetch), "KRW-A")
  expect_equal(f$n, 1)
})

test_that("a market missing from the cache triggers one refetch (new listing)", {
  f <- new_fake(lst); C <- new.env(parent = emptyenv())
  cryptoAPIs:::.cached_pairs(C, "pairs", NULL, "T", f$fetch)
  f$df <- rbind(lst, data.frame(market = "Z-KRW", symbol = "KRW-Z"))
  C$pairs$tried <- Sys.time() - 61
  expect_equal(cryptoAPIs:::.cached_pairs(C, "pairs", "Z-KRW", "T", f$fetch), "KRW-Z")
  expect_equal(f$n, 2)
})

test_that("an unknown market does not refetch again within 60 seconds", {
  f <- new_fake(lst); C <- new.env(parent = emptyenv())
  cryptoAPIs:::.cached_pairs(C, "pairs", NULL, "T", f$fetch)
  C$pairs$tried <- Sys.time() - 61
  expect_null(suppressMessages(cryptoAPIs:::.cached_pairs(C, "pairs", "NOPE-KRW", "T", f$fetch)))
  expect_null(suppressMessages(cryptoAPIs:::.cached_pairs(C, "pairs", "NOPE-KRW", "T", f$fetch)))
  expect_equal(f$n, 2)
})

test_that("an expired list whose refresh fails keeps serving the old list", {
  f <- new_fake(lst); C <- new.env(parent = emptyenv())
  cryptoAPIs:::.cached_pairs(C, "pairs", NULL, "T", f$fetch)
  f$up <- FALSE; C$pairs$at <- Sys.time() - 7 * 3600; C$pairs$tried <- Sys.time() - 61
  expect_message(r <- cryptoAPIs:::.cached_pairs(C, "pairs", "A-KRW", "T", f$fetch))
  expect_equal(r, "KRW-A")
  cryptoAPIs:::.cached_pairs(C, "pairs", "A-KRW", "T", f$fetch)
  expect_equal(f$n, 2)   # the retry is throttled during the outage
})

test_that("a failed first fetch returns NULL and caches nothing", {
  f <- new_fake(lst); f$up <- FALSE; C <- new.env(parent = emptyenv())
  expect_null(cryptoAPIs:::.cached_pairs(C, "pairs", NULL, "T", f$fetch))
  expect_false(exists("pairs", envir = C, inherits = FALSE))
  f$up <- TRUE
  expect_s3_class(cryptoAPIs:::.cached_pairs(C, "pairs", NULL, "T", f$fetch), "data.frame")
})
