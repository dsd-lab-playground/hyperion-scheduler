{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}

module Hyperion.Scheduler.TPrioQueue where

import Control.Concurrent.STM (STM, TVar, atomically, check, modifyTVar,
                               newTVarIO, readTVar, writeTVar)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.PQueue.Prio.Max   qualified as MaxQueue
import Prelude                hiding (read)

-- | An STM-based priority queue. Values are sorted from high to low
-- priority.
data TPrioQueue k a = MkTPrioQueue
  { queueVar     :: TVar (MaxQueue.MaxPQueue k a)
  , elemPriority :: a -> k
  }

-- | Create a new TPrioQueue with the given priority function.
new :: MonadIO m => (a -> k) -> m (TPrioQueue k a)
new prio = liftIO $ do
  qVar <- newTVarIO MaxQueue.empty
  pure (MkTPrioQueue qVar prio)

-- | Add an element to the TPrioQueue.
write :: (MonadIO m, Ord k) => TPrioQueue k a -> a -> m ()
write (MkTPrioQueue qVar prio) x =
  liftIO $ atomically $ modifyTVar qVar (MaxQueue.insert (prio x) x)

-- | Read the first element of a TPrioQueue and remove it from the
-- queue. Blocks if the queue is empty. Modeled on 'readTQueue'
read :: Ord k => TPrioQueue k a -> STM a
read (MkTPrioQueue qVar _) = do
  queue <- readTVar qVar
  check $ not (MaxQueue.null queue)
  let ((_, x), queue') = MaxQueue.deleteFindMax queue
  writeTVar qVar queue'
  pure x

-- | Number of elements in the queue.
size :: TPrioQueue k a -> STM Int
size (MkTPrioQueue qVar _) = MaxQueue.size <$> readTVar qVar

-- | Return the first element of a TPrioQueue, or Nothing if
-- the queue is empty. Does not block. Modeled on 'tryPeekTQueue'.
tryPeek :: TPrioQueue k a -> STM (Maybe a)
tryPeek (MkTPrioQueue qVar _) = do
  queue <- readTVar qVar
  pure $ fmap snd $ MaxQueue.getMax queue

-- | lab (bootstrap-compute #1064): the first @n@ elements, highest priority first. Does not block.
peekN :: Ord k => Int -> TPrioQueue k a -> STM [a]
peekN n (MkTPrioQueue qVar _) = map snd . MaxQueue.take n <$> readTVar qVar

-- | lab (bootstrap-compute #1064): remove the first element, among the first @n@, that satisfies the predicate, and
-- return it. The others go back with their priorities. Nothing changes if none of the first @n@ satisfies it.
removeFirstWhere :: Ord k => Int -> (a -> Bool) -> TPrioQueue k a -> STM (Maybe a)
removeFirstWhere n p (MkTPrioQueue qVar _) = do
  queue <- readTVar qVar
  let (front, rest) = MaxQueue.splitAt n queue
  case break (p . snd) front of
    (_, []) -> pure Nothing
    (before, (_, x) : after) -> do
      writeTVar qVar $ foldr (uncurry MaxQueue.insert) rest (before ++ after)
      pure (Just x)
