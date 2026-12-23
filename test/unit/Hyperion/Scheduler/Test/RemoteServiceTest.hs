{-# LANGUAGE LambdaCase          #-}
{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE StaticPointers      #-}

-- | 'withRemoteService': a service that does not start, or ends too early, is an
-- error and not a wait without end. Runs local 'Job's.
module Hyperion.Scheduler.Test.RemoteServiceTest (runTest) where

import Control.Concurrent                (forkIO, myThreadId, threadDelay)
import Control.Distributed.Process       (Closure, Process, ProcessId, SendPort,
                                          getProcessInfo, getSelfPid, send,
                                          sendChan)
import Control.Distributed.Process       qualified as Process
import Control.Distributed.Process.Async (waitTimeout)
import Control.Exception                 (AssertionFailed (..), ErrorCall (..),
                                          throwIO, throwTo)
import Control.Monad                     (unless)
import Control.Monad.Catch               (try)
import Control.Monad.IO.Class            (liftIO)
import Control.Monad.Reader              (asks, lift)
import Data.Either                       (isLeft)
import Data.Map.Strict                   qualified as Map
import Data.Maybe                        (isJust, isNothing)
import Hyperion                          (Job, JobEnv (..), WorkerAddr, cAp,
                                          cPure, remoteEvalOnWorker)
import Hyperion.Job                      (runJobLocal')
import Hyperion.Scheduler.RemoteUtil     (RemoteService (..),
                                          RemoteServiceLost (..),
                                          spawnForService, startRemoteService,
                                          stopRemoteService,
                                          withRemoteServiceWithin)
import System.Timeout                    (timeout)

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | A service that ends when it is sent @()@.
patientService :: SendPort ProcessId -> Process ()
patientService startupPort = do
  getSelfPid >>= sendChan startupPort
  Process.expect

-- | A service that ends by itself soon after it has started.
shortService :: SendPort ProcessId -> Process ()
shortService startupPort = do
  getSelfPid >>= sendChan startupPort
  liftIO $ threadDelay 100_000

-- | A service that fails soon after it has started.
failingService :: SendPort ProcessId -> Process ()
failingService startupPort = do
  shortService startupPort
  liftIO $ throwIO $ ErrorCall "the service failed"

-- | A service that fails in a part of its work that has a process of its own.
partlyFailingService :: SendPort ProcessId -> Process ()
partlyFailingService startupPort = do
  servicePid <- getSelfPid
  sendChan startupPort servicePid
  _ <- spawnForService servicePid $ liftIO $ do
    threadDelay 100_000
    throwIO $ ErrorCall "a request failed"
  Process.expect

-- | A service that fails before it has started.
stillbornService :: SendPort ProcessId -> Process ()
stillbornService _ = liftIO $ throwIO $ ErrorCall "the service failed"

-- | A service that never says that it has started.
silentService :: SendPort ProcessId -> Process ()
silentService _ = liftIO $ threadDelay 60_000_000

-- | A service that starts, and does not end when it is asked to.
stubbornService :: SendPort ProcessId -> Process ()
stubbornService startupPort = do
  getSelfPid >>= sendChan startupPort
  liftIO $ threadDelay 60_000_000

-- | Interrupt the stop of the service, as the loss of another one does. Whether
-- the process that launched it ends all the same.
endsAfterInterruptedStop :: (SendPort ProcessId -> Closure (Process ())) -> Job Bool
endsAfterInterruptedStop mkService = do
  addr <- onlyNode
  service <- startRemoteService 10 "test service" (remoteEvalOnWorker addr) mkService
  stopping <- liftIO myThreadId
  _ <- liftIO $ forkIO $ do
    threadDelay 200_000
    throwTo stopping $ ErrorCall "interrupted"
  stopped <- try @_ @ErrorCall $ lift $ stopRemoteService (`send` ()) service
  ended <- lift $ waitTimeout 5_000_000 service.launching
  pure $ isLeft stopped && isJust ended

onlyNode :: Job WorkerAddr
onlyNode = asks (Map.keys . jobWorkerLauncherMap) >>= \case
  [addr] -> pure addr
  addrs  -> error $ "expected one node: " <> show addrs

-- | Run the action with the service, in a local job.
runWithService
  :: (SendPort ProcessId -> Closure (Process ())) -> (ProcessId -> Job a) -> Job a
runWithService service use = do
  addr <- onlyNode
  -- A service here has 2 s to start.
  withRemoteServiceWithin 2 "test service" (remoteEvalOnWorker addr) service (`send` ()) use

runTest :: IO ()
runTest = do
  let
    patient startupPort   = static patientService `cAp` cPure startupPort
    short startupPort     = static shortService `cAp` cPure startupPort
    failing startupPort   = static failingService `cAp` cPure startupPort
    partlyFailing startupPort = static partlyFailingService `cAp` cPure startupPort
    stillborn startupPort = static stillbornService `cAp` cPure startupPort
    silent startupPort    = static silentService `cAp` cPure startupPort
    stubborn startupPort  = static stubbornService `cAp` cPure startupPort
    -- Longer than the time after which the test fails.
    useForLong _ = liftIO $ threadDelay 60_000_000
    hasEnded pid = lift $ isNothing <$> getProcessInfo pid
  results <- timeout 30_000_000 $ runJobLocal' $ do
    pid <- runWithService patient pure
    ended <- hasEnded pid
    failedUse <- try @_ @ErrorCall $ runWithService patient $ \_ ->
      liftIO $ throwIO $ ErrorCall "the use failed"
    lost <- mapM (\service -> try $ runWithService service useForLong)
      [short, failing, partlyFailing, stillborn, silent]
    -- An exception thrown to this thread late would end this wait.
    liftIO $ threadDelay 200_000
    launcherEnded <- endsAfterInterruptedStop stubborn
    pure (ended, failedUse, lost, launcherEnded)
  case results of
    Nothing -> throwIO $ AssertionFailed "FAILED: a service that is lost is noticed"
    Just (ended, failedUse, lost, launcherEnded) -> do
      expect "the service has ended after its use" ended
      expect "an exception of the use is rethrown" $ isLeft failedUse
      expect "a service that ends, fails (also in a part of its work) or does not start is an error" $
        map lostReason lost == ["ended", "ended", "ended", "did not start", "did not start"]
      expect "what launched a service ends also if the stop is interrupted" launcherEnded
      putStrLn "All remote service tests passed."
  where
    -- The reason up to the details of how the process ended.
    lostReason (Left (e :: RemoteServiceLost)) = takeWhile (/= ':') e.reason
    lostReason (Right ())                      = "not lost"
