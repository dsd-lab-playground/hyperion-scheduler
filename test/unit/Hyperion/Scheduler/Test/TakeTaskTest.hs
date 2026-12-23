-- | What becomes of the shared queue while a node asks for disk space for the
-- first task, and when it is refused.
module Hyperion.Scheduler.Test.TakeTaskTest (runTest) where

import Control.Concurrent.STM                      (atomically, readTVarIO)
import Control.Concurrent.Utils                    (mkExclusiveLock)
import Control.Exception                           (AssertionFailed (..),
                                                    throwIO)
import Control.Monad                               (unless)
import Data.IORef                                  (newIORef)
import Hyperion.Scheduler.RunTasks.TakeTask        (takeTask)
import Hyperion.Scheduler.RunTasks.TChangeNotifier (newChangeNotifierIO)
import Hyperion.Scheduler.TPrioQueue               qualified as TPrioQueue
import System.Timeout                              (timeout)

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

runTest :: IO ()
runTest = do
  queue <- TPrioQueue.new id
  changes <- newChangeNotifierIO
  lock <- mkExclusiveLock
  atomically $ mapM_ (TPrioQueue.write queue) [3, 2, 1 :: Int]
  nodeA <- newIORef False
  nodeB <- newIORef False
  let
    first = atomically $ TPrioQueue.tryPeek queue
    -- The result, and how many changes of the queue were announced.
    announced action = do
      before <- readTVarIO changes
      result <- action
      after <- readTVarIO changes
      pure (result, after - before)
    -- A node tries to take a task, with the given answer to its request.
    try node fits answer = takeTask queue changes lock node fits (const answer)
    -- Node B tries to take a task, but does not wait for the lock for long.
    tryB = timeout 100000 $ try nodeB (const True) (pure True)

  tooLarge <- announced $ try nodeA (< 3) (fail "asked for a task that does not fit")
  expect "a task that does not fit stays first, and nothing is announced" $
    tooLarge == (Left (Just 3), 0)

  refused <- announced $ try nodeA (const True) (pure False)
  firstAfterRefusal <- first
  expect "a refused task is back in the queue, and that is announced" $
    refused == (Left (Just 3), 1) && firstAfterRefusal == Just 3

  refusedAgain <- announced $ try nodeA (const True) $ do
    other <- tryB
    expect "a node that was refused last time keeps the others waiting" $ other == Nothing
    pure False
  firstAfterSecond <- first
  expect "if it is refused again, the task is back and nothing is announced" $
    refusedAgain == (Left (Just 3), 0) && firstAfterSecond == Just 3

  taken <- announced $ try nodeA (const True) (pure True)
  expect "it takes the task when there is room, and that is announced" $ taken == (Right 3, 1)

  overtaken <- try nodeA (const True) $ do
    other <- tryB
    expect "after that another node can take the next task meanwhile" $ other == Just (Right 1)
    pure True
  expect "and the node has its own task" $ overtaken == Right 2

  empty <- announced $ try nodeA (const True) (fail "asked without a task")
  expect "an empty queue gives no task" $ empty == (Left Nothing, 0)
  putStrLn "All task taking tests passed."
