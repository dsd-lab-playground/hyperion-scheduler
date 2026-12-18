-- | Pure unit tests for 'criticalPathPriorities' (bootstrap-compute #1345): the example of TaskPriority.hs's comment, and a
-- task with two reverse dependencies, where the maximal priority must be the one compared from the root down.
module Hyperion.Scheduler.Test.TaskPriorityTest where

import Control.Exception                      (AssertionFailed (..), throwIO)
import Control.Monad                          (unless)
import Data.Graph                             qualified as Graph
import Data.IntMap.Strict                     qualified as IntMap
import Data.Time.Clock                        (NominalDiffTime)
import Hyperion.Scheduler.RunTasks.TaskPriority (CriticalPathPriority (..),
                                               criticalPathPriorities)

-- | Priorities of tasks 0..n-1, given each task's dependencies and critical path time.
priorities :: [(Int, [Int], NominalDiffTime)] -> IntMap.IntMap CriticalPathPriority
priorities ts = criticalPathPriorities deps revDeps (IntMap.fromList [ (v, t) | (v, _, t) <- ts ])
  where
    n = length ts
    deps    = Graph.buildG (0, n - 1) [ (v, d) | (v, ds, _) <- ts, d <- ds ]
    revDeps = Graph.buildG (0, n - 1) [ (d, v) | (v, ds, _) <- ts, d <- ds ]

check :: String -> IntMap.IntMap CriticalPathPriority -> [(Int, [NominalDiffTime])] -> IO ()
check name got want = do
  let bad = [ (v, w, IntMap.lookup v got) | (v, w) <- want, IntMap.lookup v got /= Just (CriticalPathPriority w) ]
  unless (null bad) $ throwIO $ AssertionFailed $ "TaskPriorityTest " <> name <> ": (task, wanted, got) " <> show bad
  putStrLn ("TaskPriorityTest " <> name <> ": OK")

runTest :: IO ()
runTest = do
  -- TaskPriority.hs's example: A -> B -> C <- B' <- A', and D -> E (an arrow points from a dependency to the task using it).
  -- Tasks: A 0, B 1, C 2, A' 3, B' 4, D 5, E 6; critical path times t(A) 1, t(AB) 21, t(ABC) 70, t(A') 9, t(A'B') 19, t(D) 5, t(DE) 11.
  check "comment's example"
    (priorities [ (0, [], 1), (1, [0], 21), (2, [1, 4], 70), (3, [], 9), (4, [3], 19), (5, [], 6), (6, [5], 11) ])
    [ (0, [70, 21, 1]), (1, [70, 21]), (2, [70]), (3, [70, 19, 9]), (4, [70, 19]), (5, [11, 6]), (6, [11]) ]
  -- X (0) is a dependency of P (1) and Q (2). P feeds the root R1 (3, time 100), Q the root R2 (4, time 90), and Q's own time
  -- (60) is larger than P's (50). X is on R1's path: [100, 50, 10]. Comparing the lists own time first gave Q's, [90, 60, 10].
  check "two reverse dependencies"
    (priorities [ (0, [], 10), (1, [0], 50), (2, [0], 60), (3, [1], 100), (4, [2], 90) ])
    [ (0, [100, 50, 10]), (1, [100, 50]), (2, [90, 60]), (3, [100]), (4, [90]) ]
