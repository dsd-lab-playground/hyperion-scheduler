{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DerivingStrategies    #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE StrictData            #-}

-- | How long a task waited for a node, and what for.
module Hyperion.Scheduler.TaskWait
  ( TaskWait (..)
  , noWait
  , Resource (..)
  ) where

import Data.Aeson      (FromJSON, FromJSONKey (..), ToJSON, ToJSONKey (..),
                        defaultJSONKeyOptions, genericFromJSONKey,
                        genericToJSONKey)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Time.Clock (UTCTime)
import GHC.Generics    (Generic)

-- | What a task needs of a node.
data Resource
  = Cpus
  | Memory
  | LocalStorage
  deriving stock (Eq, Ord, Show, Enum, Bounded, Generic)
  deriving anyclass (ToJSON, FromJSON)

-- | As names, so that a map is a JSON object.
instance ToJSONKey Resource where
  toJSONKey = genericToJSONKey defaultJSONKeyOptions

instance FromJSONKey Resource where
  fromJSONKey = genericFromJSONKey defaultJSONKeyOptions

-- | A task’s wait from the start of enqueueing to a successful reservation.
--
-- A node with a free CPU looks at the first task of the queue, and leaves it there
-- if it has too little of something for it. The tasks behind it are then not
-- offered, though some might have fitted. A task without 'firstShortages' waited
-- for its turn or for any CPU to become free, or its node was slow to answer whether
-- it had room for the task's files.
--
-- The time from a shortage to 'taken' is not all lost: a task of higher priority can
-- come first meanwhile, and the free CPUs can get other work. The records of a
-- completed run allow an estimate of CPU use. A node assigns final CPU
-- counts after taking a batch, so they need not apply at the time of taking.
data TaskWait = MkTaskWait
  { queued         :: UTCTime
    -- ^ When the batch was ready to enqueue, including any wait for the queue
    -- lock. For the tasks that a node starts with,
    -- which are never in the queue, the same as 'taken'.
  , taken          :: UTCTime
    -- ^ When a node had taken it, with room for its files. The node may then take
    -- more tasks before it starts them all.
  , firstShortages :: Map Resource UTCTime
    -- ^ For each resource, when a node with a free CPU first left the task in
    -- the queue because it had too little of it. Not always the same node.
  }
  deriving stock (Eq, Ord, Show, Generic)
  deriving anyclass (ToJSON, FromJSON)

-- | The wait of a task that was taken at the given time, as soon as it could be.
noWait :: UTCTime -> TaskWait
noWait time = MkTaskWait
  { queued         = time
  , taken          = time
  , firstShortages = Map.empty
  }
