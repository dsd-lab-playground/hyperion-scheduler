{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE StaticPointers      #-}

-- | 'withRemoteService': a service that does not start, or ends too early, is an
-- error and not a wait without end. Runs local 'Job's.
module Hyperion.Scheduler.Test.RemoteServiceTest (runTest) where

import Control.Concurrent            (threadDelay)
import Control.Distributed.Process   (Closure, Process, ProcessId, SendPort,
                                      getProcessInfo, getSelfPid, send,
                                      sendChan)
import Control.Distributed.Process   qualified as Process
import Control.Exception             (AssertionFailed (..), ErrorCall (..),
                                      throwIO)
import Control.Monad                 (unless)
import Control.Monad.Catch           (try)
import Control.Monad.IO.Class        (liftIO)
import Control.Monad.Reader          (asks, lift)
import Data.Either                   (isLeft)
import Data.Map.Strict               qualified as Map
import Data.Maybe                    (isNothing)
import Hyperion                      (Job, JobEnv (..), cAp, cPure,
                                      remoteEvalOnWorker)
import Hyperion.Job                  (runJobLocal')
import Hyperion.Scheduler.RemoteUtil (RemoteServiceLost (..), withRemoteService)
import System.Timeout                (timeout)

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

-- | A service that fails before it has started.
stillbornService :: SendPort ProcessId -> Process ()
stillbornService _ = liftIO $ throwIO $ ErrorCall "the service failed"

-- | Run the action with the service, in a local job.
runWithService
  :: (SendPort ProcessId -> Closure (Process ())) -> (ProcessId -> Job a) -> Job a
runWithService service use = do
  addrs <- asks (Map.keys . jobWorkerLauncherMap)
  case addrs of
    [addr] -> withRemoteService "test service" (remoteEvalOnWorker addr) service (`send` ()) use
    _      -> error $ "expected one node: " <> show addrs

runTest :: IO ()
runTest = do
  let
    patient startupPort   = static patientService `cAp` cPure startupPort
    short startupPort     = static shortService `cAp` cPure startupPort
    failing startupPort   = static failingService `cAp` cPure startupPort
    stillborn startupPort = static stillbornService `cAp` cPure startupPort
    -- Longer than the time after which the test fails.
    useForLong _ = liftIO $ threadDelay 60_000_000
    hasEnded pid = lift $ isNothing <$> getProcessInfo pid
  results <- timeout 30_000_000 $ runJobLocal' $ do
    pid <- runWithService patient pure
    ended <- hasEnded pid
    failedUse <- try @_ @ErrorCall $ runWithService patient $ \_ ->
      liftIO $ throwIO $ ErrorCall "the use failed"
    lost <- mapM (\service -> try $ runWithService service useForLong) [short, failing, stillborn]
    -- An exception thrown to this thread late would end this wait.
    liftIO $ threadDelay 200_000
    pure (ended, failedUse, lost)
  case results of
    Nothing -> throwIO $ AssertionFailed "FAILED: a service that is lost is noticed"
    Just (ended, failedUse, lost) -> do
      expect "the service has ended after its use" ended
      expect "an exception of the use is rethrown" $ isLeft failedUse
      expect "a service that ends, fails or does not start during its use is an error" $
        map lostReason lost == ["ended", "ended", "did not start"]
      putStrLn "All remote service tests passed."
  where
    -- The reason up to the details of how the process ended.
    lostReason (Left (e :: RemoteServiceLost)) = takeWhile (/= ':') e.reason
    lostReason (Right ())                      = "not lost"
