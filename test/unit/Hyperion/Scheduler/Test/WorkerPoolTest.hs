{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}

-- | 'deleteNodeWorkerPool' leaves no worker running, also if it is interrupted.
-- Runs a local 'Job'.
module Hyperion.Scheduler.Test.WorkerPoolTest (runTest) where

import Control.Concurrent
import Control.Distributed.Process        (ProcessId, getProcessInfo)
import Control.Distributed.Process.Async  qualified as Async
import Control.Exception                  (AssertionFailed (..), ErrorCall (..),
                                           throwIO)
import Control.Monad                      (forM, unless, void)
import Control.Monad.Catch                (mask_, try, uninterruptibleMask_)
import Control.Monad.IO.Class             (liftIO)
import Control.Monad.Reader               (asks, lift)
import Data.Either                        (isLeft)
import Data.Map.Strict                    qualified as Map
import Data.Maybe                         (isJust)
import Hyperion                           (Job, JobEnv (..))
import Hyperion.Job                       (runJobLocal')
import Hyperion.Scheduler.ConcurrentQueue (newQueue, writeQueue)
import Hyperion.Scheduler.RemoteUtil      (asyncLocalJob)
import Hyperion.Scheduler.ReusableWorker  (ReusableWorker (..))
import Hyperion.Scheduler.WorkerPool

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | A pool whose workers all have their 'ReusableWorker' running, and the
-- processes of those.
startPool :: Int -> Job (NodeWorkerPool, [ProcessId])
startPool numWorkers = do
  addr <- asks (head . Map.keys . jobWorkerLauncherMap)
  let ids = map (WorkerCpuId addr) [0 .. numWorkers - 1]
  -- The supervisor launches workers for single tasks only.
  workers <- forM ids $ \i -> newTWorker i "/dev/null" (error "WorkerPoolTest: no supervisor")
  -- Each is started by a process that then ends, as a task does: that process
  -- is linked to the worker.
  mapM (asyncLocalJob . void . toReusableWorker) workers >>= lift . mapM_ Async.wait
  pids <- forM workers $ \w -> do
    ReusableWorker pid <- toReusableWorker w
    pure pid
  idleWorkers <- liftIO newQueue
  liftIO $ mapM_ (writeQueue idleWorkers) ids
  cpuTimeVar <- liftIO $ newMVar 0
  pure (NodeWorkerPool { workerMap = Map.fromList (zip ids workers), idleWorkers, cpuTimeVar }, pids)

-- | How many of the processes still run after the time that a stop takes.
countLeft :: [ProcessId] -> Job Int
countLeft pids = do
  liftIO $ threadDelay 2_000_000
  length . filter isJust <$> lift (mapM getProcessInfo pids)

-- | Run the action as a release of 'bracket' runs, with an exception that
-- already waits for it to become interruptible.
withWaitingException :: Job () -> Job ()
withWaitingException act = do
  this <- liftIO myThreadId
  mask_ $ do
    _ <- liftIO $ forkIO $ throwTo this $ ErrorCall "interrupted"
    uninterruptibleMask_ $ liftIO $ threadDelay 50_000
    act

runTest :: IO ()
runTest = do
  (left, interrupted, leftInterrupted) <- runJobLocal' $ do
    (pool, pids) <- startPool 8
    deleteNodeWorkerPool pool
    left <- countLeft pids
    (pool', pids') <- startPool 8
    interrupted <- try @_ @ErrorCall $ withWaitingException $ deleteNodeWorkerPool pool'
    leftInterrupted <- countLeft pids'
    pure (left, interrupted, leftInterrupted)
  expect "no worker is left after its pool is deleted" $ left == 0
  expect "deleting a pool can be interrupted" $ isLeft interrupted
  expect "no worker is left then either" $ leftInterrupted == 0
