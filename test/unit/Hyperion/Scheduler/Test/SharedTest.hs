-- | 'Shared': a value is evaluated when it is written, and not by its next reader.
module Hyperion.Scheduler.Test.SharedTest (runTest) where

import Control.Exception                  (AssertionFailed (..), ErrorCall (..),
                                           throwIO, try)
import Control.Monad                      (unless)
import Hyperion.Scheduler.RunTasks.Shared (newShared, readShared, withWrite_)

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

runTest :: IO ()
runTest = do
  shared <- newShared (1 :: Int)
  failedWrite <- try $ withWrite_ shared (\_ -> error "evaluated")
  expect "a value is evaluated when it is written" $
    failedWrite == Left (ErrorCall "evaluated")
  afterFailure <- readShared shared
  expect "a write that fails leaves the value as it was" $ afterFailure == 1
  withWrite_ shared (+ 1)
  afterWrite <- readShared shared
  expect "a write after a failed one is done" $ afterWrite == 2
  putStrLn "All Shared tests passed."
