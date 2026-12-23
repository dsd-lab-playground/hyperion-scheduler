{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE RecordWildCards       #-}

-- | Tells when a run can no longer go on: the next task in the queue fits on no
-- node, and nothing is under way that could make room for it.
--
-- A node that fails to take the next task has not failed for good while a task
-- is unsettled: started, and its files not yet cleaned up. Nor if anything has
-- changed since it tried: it is about to try again.
module Hyperion.Scheduler.RunTasks.StallDetector
  ( StallDetector
  , newStallDetector
  , recordStarted
  , recordSettled
  , recordAttempt
  , waitForStall
  ) where

import Control.Concurrent.STM                      (STM, TVar, check,
                                                    modifyTVar', newTVarIO,
                                                    readTVar, retry, writeTVar)
import Data.Map.Strict                             (Map)
import Data.Map.Strict                             qualified as Map
import Hyperion.Scheduler.RunTasks.TChangeNotifier (TChangeNotifier,
                                                    notifyChange)

data StallDetector node a = MkStallDetector
  { changes        :: TChangeNotifier
  , unsettledTasks :: TVar Int
    -- | For each node, the task that it last failed to take and the count of
    -- changes when it tried; 'Nothing' if it took one, or the queue was empty.
  , failedAttempts :: Map node (TVar (Maybe (Integer, a)))
  }

-- | The notifier must be notified of every change of the queue, after it is made.
newStallDetector :: Ord node => TChangeNotifier -> [node] -> IO (StallDetector node a)
newStallDetector changes nodes = do
  unsettledTasks <- newTVarIO 0
  failedAttempts <- traverse (const (newTVarIO Nothing)) $ Map.fromList [ (n, ()) | n <- nodes ]
  pure MkStallDetector{..}

-- | So many tasks are about to start. To be called before the node that starts
-- them tries to take another.
recordStarted :: StallDetector node a -> Int -> STM ()
recordStarted detector n = modifyTVar' detector.unsettledTasks (+ n)

-- | So many tasks have ended, the tasks that they allow are in the queue, and
-- their files that are no longer needed are deleted. Notifies of the change.
recordSettled :: StallDetector node a -> Int -> STM ()
recordSettled detector n = do
  modifyTVar' detector.unsettledTasks (subtract n)
  notifyChange detector.changes

-- | The node tried to take a task, having read the given count of changes.
-- Records the task that it failed to take, if any.
recordAttempt :: Ord node => StallDetector node a -> node -> Integer -> Maybe a -> STM ()
recordAttempt detector node numChanges failed =
  writeTVar (detector.failedAttempts Map.! node) $ (numChanges,) <$> failed

-- | Waits until the run can no longer go on, and returns the task it stopped at.
waitForStall :: StallDetector node a -> STM a
waitForStall detector = do
  unsettled <- readTVar detector.unsettledTasks
  check $ unsettled == 0
  numChanges <- readTVar detector.changes
  attempts <- traverse readTVar $ Map.elems detector.failedAttempts
  -- Since the last change all have looked at the same queue, so at the same task.
  -- (If a node lets others look while it has the first task in hand, it announces
  -- a change before its own attempt is recorded. See 'takeTask'.)
  case sequence attempts of
    Just failed@((_, task) : _) | all ((== numChanges) . fst) failed -> pure task
    _                                                                -> retry
