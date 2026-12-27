{-# LANGUAGE OverloadedRecordDot #-}

-- | What becomes of the shared queue while a node asks for disk space for the
-- first task, and when it is refused.
module Hyperion.Scheduler.Test.TakeTaskTest (runTest) where

import Control.Concurrent.STM                      (atomically, readTVarIO)
import Control.Concurrent.Utils                    (mkExclusiveLock)
import Control.Exception                           (AssertionFailed (..),
                                                    throwIO)
import Control.Monad                               (unless)
import Data.Functor.Identity                       (Identity (..))
import Data.IORef                                  (newIORef)
import Data.Map.Strict                             qualified as Map
import Data.Set                                    qualified as Set
import Hyperion.Scheduler.RunTasks.QueuedTask      (finishWait, newQueuedTasks,
                                                    recordShortages)
import Hyperion.Scheduler.RunTasks.TakeTask        (LeftInQueue (..),
                                                    takeTask)
import Hyperion.Scheduler.RunTasks.TChangeNotifier (newChangeNotifierIO)
import Hyperion.Scheduler.TaskWait                 (Resource (..),
                                                    TaskWait (..))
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
    -- It has too little of the given resources for a task as large as 3.
    try node lacking answer = takeTask queue changes lock node
      (\task -> if task < 3 then Set.empty else lacking) (const answer)
    leftForDisk task = Left $ Just $ MkLeftInQueue task $ Set.singleton LocalStorage
    -- Node B tries to take a task, but does not wait for the lock for long.
    tryB = timeout 100000 $ try nodeB Set.empty (pure True)

  let lacking = Set.fromList [Cpus, Memory]
  tooLarge <- announced $ try nodeA lacking (fail "asked for a task that does not fit")
  expect "a task that does not fit stays first, with what it lacks, and nothing is announced" $
    tooLarge == (Left (Just (MkLeftInQueue 3 lacking)), 0)

  refused <- announced $ try nodeA Set.empty (pure False)
  firstAfterRefusal <- first
  expect "a refused task is back in the queue, and that is announced" $
    refused == (leftForDisk 3, 1) && firstAfterRefusal == Just 3

  refusedAgain <- announced $ try nodeA Set.empty $ do
    other <- tryB
    expect "a node that was refused last time keeps the others waiting" $ other == Nothing
    pure False
  firstAfterSecond <- first
  expect "if it is refused again, the task is back and nothing is announced" $
    refusedAgain == (leftForDisk 3, 0) && firstAfterSecond == Just 3

  taken <- announced $ try nodeA Set.empty (pure True)
  expect "it takes the task when there is room, and that is announced" $ taken == (Right 3, 1)

  overtaken <- try nodeA Set.empty $ do
    other <- tryB
    expect "after that another node can take the next task meanwhile" $ other == Just (Right 1)
    pure True
  expect "and the node has its own task" $ overtaken == Right 2

  empty <- announced $ try nodeA Set.empty (fail "asked without a task")
  expect "an empty queue gives no task" $ empty == (Left Nothing, 0)

  testWait
  putStrLn "All task taking tests passed."

-- | A task remembers when each resource was first too little for it.
testWait :: IO ()
testWait = do
  queuedTask <- runIdentity <$> newQueuedTasks (Identity ())
  recordShortages queuedTask $ Set.fromList [Memory]
  first <- finishWait queuedTask
  recordShortages queuedTask $ Set.fromList [Memory, LocalStorage]
  second <- finishWait queuedTask
  expect "a later shortage of the same resource does not replace the first" $
    Map.keys first.shortages == [Memory] &&
    Map.keys second.shortages == [Memory, LocalStorage] &&
    Map.lookup Memory first.shortages == Map.lookup Memory second.shortages
  expect "shortages come after joining the queue and before being taken" $
    all (\time -> second.queued <= time && time <= second.taken) second.shortages
