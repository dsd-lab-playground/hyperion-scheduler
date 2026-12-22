{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase            #-}

-- | The tasks that a run starts with: a run with a task that no node could ever
-- take from the queue is refused before it starts. No files, no cluster.
module Hyperion.Scheduler.Test.TaskDistributionTest (runTest) where

import Control.Exception                            (AssertionFailed (..),
                                                     displayException, throwIO)
import Control.Monad                                (unless)
import Data.List                                    (isInfixOf)
import Data.Map.Strict                              qualified as Map
import Data.Set                                     qualified as Set
import Hyperion.OsString                            (fromString)
import Hyperion.Scheduler.Config                    (Config (..))
import Hyperion.Scheduler.RunTasks.TaskDistribution (distributeInitialTasks)
import Hyperion.Scheduler.Task.EstimatedTask        (estimateTask, prepareStats)
import Hyperion.Scheduler.TaskGraph                 qualified as TaskGraph
import Hyperion.Scheduler.Test.TaskMapTest          (TestTask (..), noInputs,
                                                     p1, q, testTask)
import Hyperion.Scheduler.Types                     (Node (..))
import Hyperion.WorkerCpuPool                       (WorkerAddr (..))

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | How many of these tasks, none depending on another, a node with 4 CPUs
-- starts with and leaves for the queue; or the error.
distribute :: [TestTask] -> Either String (Int, Int)
distribute tasks = case distributeInitialTasks config [node] graph (const ()) of
  Left err             -> Left (displayException err)
  Right (allocs, rest) -> Right (sum (Map.size <$> allocs), length rest)
  where
    graph = TaskGraph.fromEdges $ Map.fromList
      [ (estimateTask (prepareStats mempty []) noInputs t, Set.empty) | t <- tasks ]
    storage = fromString "/node-local"
    config = MkConfig
      { nodeMemory           = 1000
      , nodeLocalStorageSize = 1000
      , localStoragePath     = storage
      , reportInterval       = 60
      }
    node = MkNode
      { memory           = 1000
      , cpus             = 4
      , localStoragePath = storage
      , localStorageSize = 1000
      , address          = LocalHost (fromString "localhost")
      }

runTest :: IO ()
runTest = do
  let
    atStart = testTask "AtStart" [] [q]
    -- Accepts one thread at the start of a run, but needs 5 from the queue.
    growing = (testTask "Growing" [] [p1]) { moreInQueue = 4, maxThreads = 5 }
    large   = (testTask "Large" [] [p1]) { minThreads = 5, maxThreads = 5 }
    -- Leaves no CPU at the start for another task.
    filling = (testTask "Filling" [] [q]) { minThreads = 4, maxThreads = 4 }
    whole   = (testTask "Whole" [] [p1]) { minThreads = 4, maxThreads = 4 }
    refused name = \case
      Left err -> name `isInfixOf` err && "more threads than any node" `isInfixOf` err
      Right _  -> False
  expect "tasks that fit start at once" $
    distribute [atStart, growing] == Right (2, 0)
  expect "a task with too large a minThreads is an error that names it" $
    refused "Large" (distribute [atStart, large])
  expect "so is one whose minThreads is too large only from the queue, if it is left there" $
    refused "Growing" (distribute [filling, growing])
  expect "a task that needs all CPUs of a node may be left for the queue" $
    distribute [filling, whole] == Right (1, 1)
  putStrLn "All task distribution tests passed."
