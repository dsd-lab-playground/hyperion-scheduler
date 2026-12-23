{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}

module Hyperion.Scheduler.RunTasks.NodeStatus where

import Data.Aeson                            (ToJSON (..), object, (.=))
import Data.IntMap.Strict                    (IntMap)
import Data.IntMap.Strict                    qualified as IntMap
import Data.Map.Strict                       (Map)
import Data.Map.Strict                       qualified as Map
import Hyperion.Scheduler.Task.EstimatedTask (EstimatedTask, taskMemoryEstimate)
import Hyperion.Scheduler.Types              (MemorySize, NumCPUs)

-- | Currently in-use resources on a node
data NodeStatus = MkNodeStatus
  { cpusInUse    :: NumCPUs    -- ^ CPUs currently in use on a node
  , memoryInUse  :: MemorySize -- ^ Memory currently in use on a node
  , cpuHistogram :: Histogram  -- ^ Histogram of tasks organized by cpu allocation
  } deriving (Eq, Ord, Show)

empty :: NodeStatus
empty = MkNodeStatus 0 0 emptyHistogram

-- | Add a task to NodeStatus
addTask :: (EstimatedTask a, NumCPUs) -> NodeStatus -> NodeStatus
addTask (task, taskCpus) status = status
  { cpusInUse    = status.cpusInUse + taskCpus
  , memoryInUse  = status.memoryInUse + taskMemoryEstimate task
  , cpuHistogram = incrHistogram taskCpus status.cpuHistogram
  }

-- | Remove a task from NodeStatus
removeTask :: (EstimatedTask a, NumCPUs) -> NodeStatus -> NodeStatus
removeTask (task, taskCpus) status = status
  { cpusInUse    = status.cpusInUse - taskCpus
  , memoryInUse  = status.memoryInUse - taskMemoryEstimate task
  , cpuHistogram = decrHistogram taskCpus status.cpuHistogram
  }

-- | As the log shows it. @tasksByCpus@ says how many tasks have each number of CPUs.
instance ToJSON NodeStatus where
  toJSON status = object
    [ "cpusInUse"        .= status.cpusInUse
    , "memoryInUseBytes" .= status.memoryInUse
    , "tasksByCpus"      .= histogramToMap status.cpuHistogram
    ]

---------- Histogram ----------

-- | A multi-set of Int's, which we use for visualizing the tasks
-- assigned to a node.
newtype Histogram = MkHistogram (IntMap Int)
  deriving (Eq, Ord, Show)

emptyHistogram :: Histogram
emptyHistogram = MkHistogram IntMap.empty

incrHistogram :: Int -> Histogram -> Histogram
incrHistogram i (MkHistogram h) = MkHistogram $ IntMap.alter incr i h
  where
    incr Nothing  = Just 1
    incr (Just j) = Just (j+1)

decrHistogram :: Int -> Histogram -> Histogram
decrHistogram i (MkHistogram h) = MkHistogram $ IntMap.alter decr i h
  where
    decr Nothing  = error "IntMap: key not found"
    decr (Just 1) = Nothing
    decr (Just j) = Just (j-1)

-- | How many times each number is in the multi-set.
histogramToMap :: Histogram -> Map Int Int
histogramToMap (MkHistogram h) = Map.fromDistinctAscList (IntMap.toAscList h)
