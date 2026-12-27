{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}

-- | Tasks in the queue, which remember what they wait for.
module Hyperion.Scheduler.RunTasks.QueuedTask
  ( QueuedTask (..)
  , newQueuedTasks
  , recordShortages
  , finishWait
  ) where

import Control.Concurrent.STM      (TVar, atomically, modifyTVar', newTVarIO,
                                    readTVarIO)
import Control.Monad.IO.Class      (MonadIO, liftIO)
import Data.Map.Strict             (Map)
import Data.Map.Strict             qualified as Map
import Data.Set                    (Set)
import Data.Time.Clock             (UTCTime, getCurrentTime)
import Hyperion.Scheduler.TaskWait (Resource, TaskWait (..))

-- | The fields but 'task' are those of 'TaskWait'.
data QueuedTask a = MkQueuedTask
  { task      :: a
  , queued    :: UTCTime
  , shortages :: TVar (Map Resource UTCTime)
  }

-- | The tasks, about to join the queue.
newQueuedTasks :: (MonadIO m, Traversable t) => t a -> m (t (QueuedTask a))
newQueuedTasks tasks = liftIO $ do
  now <- getCurrentTime
  traverse (\task -> MkQueuedTask task now <$> newTVarIO Map.empty) tasks

-- | A node with a free CPU has just left the task in the queue, because it has too
-- little of the given resources. Only the first time counts for each.
recordShortages :: MonadIO m => QueuedTask a -> Set Resource -> m ()
recordShortages queuedTask resources = liftIO $ do
  now <- getCurrentTime
  atomically $ modifyTVar' queuedTask.shortages (<> Map.fromSet (const now) resources)

-- | The wait of a task that a node has just taken.
finishWait :: MonadIO m => QueuedTask a -> m TaskWait
finishWait queuedTask = liftIO $ do
  -- In this order, so that no shortage comes after 'taken'.
  shortages <- readTVarIO queuedTask.shortages
  now <- getCurrentTime
  pure MkTaskWait { queued = queuedTask.queued, taken = now, shortages = shortages }
