-- | How a node takes its next task from the queue that all nodes share.
module Hyperion.Scheduler.RunTasks.TakeTask
  ( takeTask
  ) where

import Control.Concurrent.STM                      (atomically)
import Control.Concurrent.Utils                    (Lock, withLock)
import Control.Monad.Catch                         (MonadMask)
import Control.Monad.IO.Class                      (MonadIO, liftIO)
import Data.IORef                                  (IORef, readIORef,
                                                    writeIORef)
import Hyperion.Scheduler.RunTasks.TChangeNotifier (TChangeNotifier,
                                                    notifyChange,
                                                    notifyChangeM)
import Hyperion.Scheduler.TPrioQueue               (TPrioQueue)
import Hyperion.Scheduler.TPrioQueue               qualified as TPrioQueue

-- | Takes the first task of the queue, if the node has room for it: if it 'fits'
-- and then 'reserveFiles', a request to the node's file manager, succeeds.
-- Otherwise the task stays in the queue, and the result is the task that it could
-- not take, 'Nothing' if the queue is empty.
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
  -> (a -> m Bool)
  -> (a -> m Bool)
  -> m (Either (Maybe a) a)
takeTask queue changes lock lastRefusedVar fits reserveFiles = do
  lastRefused <- liftIO $ readIORef lastRefusedVar
  if lastRefused
    then withLock lock $ removeFirst >>= reserveOr putBack
    else withLock lock removeFirst >>= reserveOr (withLock lock . putBackAndNotify)
  where
    -- Only one who holds the lock changes the queue, so the first task is still
    -- the same when it is removed.
    removeFirst = do
      first <- liftIO $ atomically $ TPrioQueue.tryPeek queue
      hasRoom <- maybe (pure False) fits first
      if hasRoom
        then Right <$> liftIO (atomically $ TPrioQueue.read queue)
        else pure $ Left first

    putBack = liftIO . atomically . TPrioQueue.write queue

    putBackAndNotify task = liftIO $ atomically $ do
      TPrioQueue.write queue task
      notifyChange changes

    reserveOr :: (a -> m ()) -> Either (Maybe a) a -> m (Either (Maybe a) a)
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
          pure $ Left $ Just task
