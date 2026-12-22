-- | Unit tests of 'criticalPathPriorities'.
module Hyperion.Scheduler.Test.TaskPriorityTest where

import Control.Exception                        (AssertionFailed (..), throwIO)
import Control.Monad                            (forM_, unless)
import Data.IntMap.Strict                       (IntMap)
import Data.IntMap.Strict                       qualified as IntMap
import Data.Map.Strict                          qualified as Map
import Data.Set                                 qualified as Set
import Data.Time.Clock                          (NominalDiffTime)
import Hyperion.Scheduler.RunTasks.TaskPriority (CriticalPathPriority (..),
                                                 criticalPathPriorities)
import Hyperion.Scheduler.TaskGraph             qualified as TaskGraph

-- | The dependencies and the critical path time of each of the tasks 0..n-1.
type Tasks = [([Int], NominalDiffTime)]

priorities :: Tasks -> IntMap CriticalPathPriority
priorities tasks = criticalPathPriorities graph times
  where
    graph = TaskGraph.fromEdges $
      Map.fromList [ (v, Set.fromList deps) | (v, (deps, _)) <- zip [0 ..] tasks ]
    times = IntMap.fromList $ zip [0 ..] (map snd tasks)

check :: String -> Bool -> IO ()
check name ok = do
  unless ok $ throwIO $ AssertionFailed $ "TaskPriorityTest: " <> name
  putStrLn $ "ok: " <> name

-- | The example in the comment on 'CriticalPathPriority': A, B, C, A', B', D, E.
commentExample :: Tasks
commentExample = [([], 1), ([0], 21), ([1, 4], 70), ([], 9), ([3], 19), ([], 5), ([5], 11)]

-- | The first task is needed by two others. One has the larger critical path
-- time, the other is on the way to the slowest task.
sharedDependency :: Tasks
sharedDependency = [([], 10), ([0], 50), ([0], 60), ([1], 100), ([2], 90)]

-- | The same with the two users of the first task in the other order.
sharedDependencySwapped :: Tasks
sharedDependencySwapped = [([], 10), ([0], 60), ([0], 50), ([1], 90), ([2], 100)]

runTest :: IO ()
runTest = do
  check "the example in the comment" $
    priorityLists commentExample ==
      [[70, 21, 1], [70, 21], [70], [70, 19, 9], [70, 19], [11, 5], [11]]
  forM_ [sharedDependency, sharedDependencySwapped] $ \tasks -> do
    check "a shared dependency is on the way to the slowest task" $
      take 1 (priorityLists tasks) == [[100, 50, 10]]
    check "a task comes before the tasks that wait for it" $
      and [ priorities tasks IntMap.! dep > priorities tasks IntMap.! v
          | (v, (deps, _)) <- zip [0 ..] tasks, dep <- deps ]
  where
    priorityLists tasks = [ times | CriticalPathPriority times <- IntMap.elems (priorities tasks) ]
