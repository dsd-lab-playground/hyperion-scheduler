{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE StrictData            #-}

-- | Tasks in the queue, which remember what they wait for.
module Hyperion.Scheduler.RunTasks.QueuedTask
  ( QueuedTask (..)
  , newQueuedTasks
  , recordShortages
  , getTaskWait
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
  { task           :: a
  , queued         :: UTCTime
  , firstShortages :: TVar (Map Resource UTCTime)
  }

-- | The tasks, about to join the queue.
newQueuedTasks :: (MonadIO m, Traversable t) => t a -> m (t (QueuedTask a))
newQueuedTasks tasks = liftIO $ do
  now <- getCurrentTime
  traverse (\task -> MkQueuedTask task now <$> newTVarIO Map.empty) tasks

-- | A node with a free CPU has just left the task in the queue, because it has too
-- little of the given resources.
recordShortages :: MonadIO m => QueuedTask a -> Set Resource -> m ()
recordShortages queuedTask resources = liftIO $ do
  now <- getCurrentTime
  atomically $ modifyTVar' queuedTask.firstShortages $ \first ->
    Map.union first $ Map.fromSet (const now) resources

-- | The wait of a task that a node has just taken.
getTaskWait :: MonadIO m => QueuedTask a -> m TaskWait
getTaskWait queuedTask = liftIO $ do
  -- In this order, so that no shortage comes after 'taken'.
  firstShortages <- readTVarIO queuedTask.firstShortages
  now <- getCurrentTime
  pure MkTaskWait
    { queued         = queuedTask.queued
    , taken          = now
    , firstShortages = firstShortages
    }
