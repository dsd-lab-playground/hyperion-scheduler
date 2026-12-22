-- | When a run counts as stalled: only when no node can take the next task, and
-- nothing that is under way could change that.
module Hyperion.Scheduler.Test.StallDetectorTest (runTest) where

import Control.Concurrent.STM                      (STM, atomically, orElse)
import Control.Exception                           (AssertionFailed (..),
                                                    throwIO)
import Control.Monad                               (unless)
import Hyperion.Scheduler.RunTasks.StallDetector   (StallDetector,
                                                    newStallDetector,
                                                    recordAttempt,
                                                    recordSettled,
                                                    recordStarted, waitForStall)
import Hyperion.Scheduler.RunTasks.TChangeNotifier (newChangeNotifierIO,
                                                    notifyChange)

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | The task at which the run has stalled, if it has.
stalledAt :: StallDetector Int String -> STM (Maybe String)
stalledAt detector = (Just <$> waitForStall detector) `orElse` pure Nothing

runTest :: IO ()
runTest = do
  changes <- newChangeNotifierIO
  detector <- newStallDetector changes [1, 2]
  let
    fails node numChanges = recordAttempt detector node numChanges (Just "next")
    after action = atomically $ action *> stalledAt detector
  expect "a run is not stalled before its nodes have tried to take a task" . (== Nothing)
    =<< after (pure ())
  expect "nor if one node has not failed" . (== Nothing) =<< after (fails 1 0)
  expect "it is if all nodes have failed and no task is unsettled" . (== Just "next")
    =<< after (fails 2 0)
  expect "it is not if a node takes the task" . (== Nothing)
    =<< after (recordAttempt detector 2 0 Nothing)
  expect "nor while a task runs or its files are not cleaned up" . (== Nothing)
    =<< after (recordStarted detector 1 *> notifyChange changes *> fails 1 1 *> fails 2 1)
  expect "nor when they are, until the nodes have tried again" . (== Nothing)
    =<< after (recordSettled detector 1)
  expect "nor if one of them last tried before that" . (== Nothing) =<< after (fails 1 2)
  expect "it is if all have failed again" . (== Just "next") =<< after (fails 2 2)
  putStrLn "All stall detector tests passed."
