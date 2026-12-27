{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}

-- | How long a task waited for a node, and what for.
module Hyperion.Scheduler.TaskWait
  ( TaskWait (..)
  , noWait
  , Resource (..)
  ) where

import Data.Aeson      (FromJSON, FromJSONKey, ToJSON, ToJSONKey)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Time.Clock (UTCTime)
import GHC.Generics    (Generic)

-- | What a task needs of a node.
data Resource
  = Cpus
  | Memory
  | LocalStorage
  deriving (Eq, Ord, Show, Enum, Bounded, Generic, ToJSON, FromJSON, ToJSONKey, FromJSONKey)

-- | The wait of a task, from when all that it depends on was there.
--
-- Nodes with a free CPU look at the first task of the queue and take it, or leave it if they
-- lack something for it. They do not look at the tasks behind it. So a task without
-- 'shortages' waited for its turn, or for any CPU to become free. Once it has some, there
-- were free CPUs that it, and all tasks behind it, could not use.
data TaskWait = MkTaskWait
  { queued    :: UTCTime
    -- ^ When the task joined the queue. For the tasks that a node starts with,
    -- which are never in the queue, the same as 'taken'.
  , taken     :: UTCTime
    -- ^ When a node took it. The node then fetches the input files.
  , shortages :: Map Resource UTCTime
    -- ^ For each resource, when a node with a free CPU first left the task in
    -- the queue because it had too little of it.
  } deriving (Eq, Ord, Show, Generic, ToJSON, FromJSON)

-- | The wait of a task that was taken at the given time, as soon as it could be.
noWait :: UTCTime -> TaskWait
noWait time = MkTaskWait
  { queued    = time
  , taken     = time
  , shortages = Map.empty
  }
