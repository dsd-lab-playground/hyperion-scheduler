{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}

-- | How a node takes its next task from the queue that all nodes share.
module Hyperion.Scheduler.RunTasks.TakeTask
  ( takeTask
  , LeftInQueue (..)
  ) where

import Control.Concurrent.STM                      (atomically)
import Control.Concurrent.Utils                    (Lock, withLock)
import Control.Monad.Catch                         (MonadMask)
import Control.Monad.IO.Class                      (MonadIO, liftIO)
import Data.IORef                                  (IORef, readIORef,
                                                    writeIORef)
import Data.Set                                    (Set)
import Data.Set                                    qualified as Set
import Hyperion.Scheduler.RunTasks.TChangeNotifier (TChangeNotifier,
                                                    notifyChange,
                                                    notifyChangeM)
import Hyperion.Scheduler.TPrioQueue               (TPrioQueue)
import Hyperion.Scheduler.TPrioQueue               qualified as TPrioQueue
import Hyperion.Scheduler.TaskWait                 (Resource (..))

-- | The first task of the queue, which a node could not take, and what the node had
-- too little of.
data LeftInQueue a = MkLeftInQueue
  { task      :: a
  , shortages :: Set Resource
  } deriving (Eq, Show)

-- | Takes the first task of the queue, if the node has room for it: if it has no
-- 'shortagesFor' it and then 'reserveFiles', a request to the node's file manager,
-- succeeds. Otherwise the task stays in the queue, and the result is the task that
-- it could not take, 'Nothing' if the queue is empty.
--
-- The request can take long on a busy node, so the other nodes do not wait for
-- it: the task is out of the queue and the lock is free. They may take the tasks
-- behind it meanwhile, or fail to, so a task that is put back is announced as
-- a change of the queue, in the same transaction.
--
-- A node whose last request was refused keeps the lock during the next one. If
-- that is refused too, no other node has seen the queue without the task, so there
-- is nothing to announce. Otherwise nodes with full disks would wake each other
-- for ever, and the run would never count as stalled.
takeTask
  :: forall m k a . (MonadIO m, MonadMask m, Ord k)
  => TPrioQueue k a
  -> TChangeNotifier
  -> Lock
  -> IORef Bool
  -- ^ Whether the node's last request was refused. Each node has its own.
  -> (a -> Set Resource)
  -- ^ What the node has too little of for the task, local storage aside
  -> (a -> m Bool)
  -> m (Either (Maybe (LeftInQueue a)) a)
takeTask queue changes lock lastRefusedVar shortagesFor reserveFiles = do
  lastRefused <- liftIO $ readIORef lastRefusedVar
  if lastRefused
    then withLock lock $ removeFirst >>= reserveOr putBack
    else withLock lock removeFirst >>= reserveOr (withLock lock . putBackAndNotify)
  where
    removeFirst = liftIO $ atomically $ do
      first <- TPrioQueue.tryPeek queue
      case first of
        Nothing -> pure $ Left Nothing
        Just task
          | Set.null shortages -> Right <$> TPrioQueue.read queue
          | otherwise          -> pure $ Left $ Just $ MkLeftInQueue task shortages
          where shortages = shortagesFor task

    putBack = liftIO . atomically . TPrioQueue.write queue

    putBackAndNotify task = liftIO $ atomically $ do
      TPrioQueue.write queue task
      notifyChange changes

    reserveOr
      :: (a -> m ())
      -> Either (Maybe (LeftInQueue a)) a
      -> m (Either (Maybe (LeftInQueue a)) a)
    reserveOr _ (Left first) = pure $ Left first
    reserveOr onRefused (Right task) = do
      reserved <- reserveFiles task
      liftIO $ writeIORef lastRefusedVar (not reserved)
      if reserved
        then do
          notifyChangeM changes
          pure $ Right task
        else do
          onRefused task
          pure $ Left $ Just $ MkLeftInQueue task $ Set.singleton LocalStorage
