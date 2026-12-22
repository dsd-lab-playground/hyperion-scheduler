{-# LANGUAGE DeriveAnyClass             #-}
{-# LANGUAGE DerivingStrategies         #-}
{-# LANGUAGE DuplicateRecordFields      #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE LambdaCase                 #-}
{-# LANGUAGE NumericUnderscores         #-}
{-# LANGUAGE OverloadedRecordDot        #-}
{-# LANGUAGE OverloadedStrings          #-}
{-# LANGUAGE RankNTypes                 #-}
{-# LANGUAGE RecordWildCards            #-}
{-# LANGUAGE ScopedTypeVariables        #-}
{-# LANGUAGE StaticPointers             #-}
{-# LANGUAGE TypeApplications           #-}

module Hyperion.Scheduler.RemoteUtil where


import Control.Concurrent                  (forkIO, myThreadId)
import Control.Concurrent.MVar             (newEmptyMVar, putMVar, readMVar,
                                            takeMVar, tryTakeMVar)
import Control.DeepSeq                     (NFData (..))
import Control.Distributed.Process         (Closure, NodeId, Process, ProcessId,
                                            ProcessMonitorNotification (..),
                                            SendPort, kill, matchChan, matchIf,
                                            matchSTM, monitor, newChan,
                                            receiveWait, spawnLocal)
import Control.Distributed.Process.Async   (Async, AsyncResult (..), async,
                                            asyncLinked, asyncWorker, cancel,
                                            task, wait, waitSTM, waitTimeout)
import Control.Distributed.Process.Closure (SerializableDict (..))
import Control.Exception                   (BlockedIndefinitelyOnMVar (..),
                                            Exception, SomeException,
                                            fromException, handle, throwTo)
import Control.Monad.Catch                 (bracket, mask, onException, throwM,
                                            try)
import Control.Monad.IO.Class              (liftIO)
import Control.Monad.Reader                (ask, asks, runReaderT)
import Control.Monad.Trans                 (lift)
import Data.Binary                         (Binary)
import Data.Map.Strict                     qualified as Map
import Data.Time.Clock                     (UTCTime, diffUTCTime,
                                            getCurrentTime)
import Data.Typeable                       (Typeable)
import Hyperion                            (Dict (..), Job, JobEnv (..),
                                            Serializable, Static, cAp,
                                            closureDict)
import Hyperion.CallClosure                (call')
import Hyperion.Log                        qualified as Log
import Hyperion.Scheduler.Config           (Config (..))
import Hyperion.Scheduler.Types            (Node (..))
import System.Timeout                      (timeout)

-- TODO orphan instance
instance Static (Binary (SendPort ProcessId)) where
  closureDict = static Dict

-- | Get all the nodes accessible to a Job
getJobNodes :: Config -> Job [Node]
getJobNodes config = do
  addrs <- asks (Map.keys . jobWorkerLauncherMap)
  cpusPerNode <- asks jobNodeCpus
  pure $ do
    addr <- addrs
    pure $ MkNode
      { memory           = config.nodeMemory
      , cpus             = cpusPerNode
      , localStoragePath = config.localStoragePath
      , localStorageSize = config.nodeLocalStorageSize
      , address          = addr
      }


-- | Run a Job computation in a separate thread.
spawnLocalJob :: Job () -> Job ProcessId
spawnLocalJob j = do
  jobEnv <- ask
  lift $ spawnLocal $ runReaderT j jobEnv

-- | (async . task) but for Job monad
asyncLocalJob :: (Binary a, Typeable a) => Job a -> Job (Async a)
asyncLocalJob j = do
  jobEnv <- ask
  lift $ async $ task $ runReaderT j jobEnv

-- | (asyncLinked . task) but for Job monad
-- NB: here "linked" means that the task links to the parent, and will abort if it dies.
-- Parent does not link to the task!
-- Use e.g. throwOnAsyncFailed (see below) to monitor job failures.
asyncLinkedLocalJob :: (Binary a, Typeable a) => Job a -> Job (Async a)
asyncLinkedLocalJob j = do
  jobEnv <- ask
  lift $ asyncLinked $ task $ runReaderT j jobEnv

-- | Thrown to the action of 'runUntil' to stop it.
data RunUntilStopped = RunUntilStopped
  deriving (Show, Exception)

-- | Run the action until the given time. If it is not done by then, it is
-- stopped, and this returns 'Nothing'. This returns, or throws, only after the
-- action has ended, unless an exception interrupts the wait: then the action
-- is still stopped, but may not have ended yet.
runUntil :: UTCTime -> Job a -> Job (Maybe a)
runUntil deadline action = do
  jobEnv <- ask
  lift $ mask $ \restore -> do
    threadIdVar <- liftIO newEmptyMVar
    resultVar <- liftIO newEmptyMVar
    pid <- spawnLocal $ do
      liftIO $ myThreadId >>= putMVar threadIdVar
      try @_ @SomeException (restore (runReaderT action jobEnv))
        >>= liftIO . putMVar resultVar
    ref <- monitor pid
    let
      stop = do
        -- From another thread, so that an interrupt of this stop does not
        -- cancel it: throwTo blocks until the action can receive the exception.
        -- The action may have died before it recorded its ThreadId.
        _ <- liftIO $ forkIO $ handle (\BlockedIndefinitelyOnMVar -> pure ()) $
          readMVar threadIdVar >>= flip throwTo RunUntilStopped
        receiveWait
          [matchIf (\(ProcessMonitorNotification ref' _ _) -> ref' == ref) (\_ -> pure ())]
    now <- liftIO getCurrentTime
    let micros = max 0 $ ceiling (1e6 * realToFrac (diffUTCTime deadline now) :: Double)
    inTime <- restore (liftIO $ timeout micros $ takeMVar resultVar) `onException` stop
    stop
    -- The action can finish, or fail, between the timeout and the stop.
    result <- maybe (liftIO $ tryTakeMVar resultVar) (pure . Just) inTime
    case result of
      Just (Right a) -> pure (Just a)
      Just (Left e)
        | Just RunUntilStopped <- fromException e -> pure Nothing
        | otherwise                               -> throwM e
      Nothing -> pure Nothing

data AsyncFailedException= AsyncFailedException !ProcessId !String
  deriving (Show, Exception)

throwOnAsyncFailed :: (Show a) => Async a -> Process ()
throwOnAsyncFailed asyncHandle = do
  tid <- liftIO myThreadId
  let asyncPid = asyncWorker asyncHandle
  _ <- spawnLocal $ do
    result <- wait asyncHandle
    case result of
      AsyncDone _    -> return ()
      AsyncCancelled -> return ()
      _              -> liftIO $ throwTo tid $ AsyncFailedException asyncPid $ show result
  return ()

toSerializableDict :: Typeable a => Closure (Dict (Serializable a) -> SerializableDict a)
toSerializableDict = static (\Dict -> SerializableDict)

closureSerializableDict :: (Typeable a, Static (Binary a)) => Closure (SerializableDict a)
closureSerializableDict = toSerializableDict `cAp` closureDict

callOnNode :: (Typeable a, Static (Binary a)) => NodeId -> Closure (Process a) -> Process a
callOnNode = call' closureSerializableDict

-- * Services on the job's nodes

-- | A process that serves the whole run from a worker of its own.
data RemoteService = MkRemoteService
  { name      :: !String
    -- ^ For messages: what the service is, and its node.
  , pid       :: !ProcessId
  , launching :: !(Async ())
    -- ^ The local process that launched the service's worker. It lasts as long
    -- as the service, and then ends the worker.
  }

instance NFData RemoteService where
  rnf service = rnf service.name `seq` rnf service.pid

-- | A service ended, or never started, though it was still needed.
data RemoteServiceLost = MkRemoteServiceLost
  { name   :: !String
  , reason :: !String
  }
  deriving stock (Show)
  deriving anyclass (Exception)

-- | Start a service on a worker of its own, given what runs a closure on such a
-- worker. The service begins by sending its process on the given port. Throws
-- 'RemoteServiceLost' if it ends before that, for example because its worker did
-- not connect in time.
startRemoteService
  :: String
  -> (Closure (Process ()) -> Job ())
  -> (SendPort ProcessId -> Closure (Process ()))
  -> Job RemoteService
startRemoteService name runOnWorker mkService = do
  (startupPort, startupReplies) <- lift newChan
  launching <- asyncLocalJob $ runOnWorker $ mkService startupPort
  let
    awaitStart = receiveWait
      [ matchChan startupReplies pure
      , matchSTM (waitSTM launching) $ \result ->
          Log.throw $ MkRemoteServiceLost name $ "did not start: " <> show result
      ]
  pid <- lift $ awaitStart `onException` cancel launching
  Log.info "Started" (name, pid)
  pure MkRemoteService{..}

-- | Ask the service to stop, as the given action does, and wait until its worker
-- has been told to shut down. A service that takes more than 30 s is left behind.
stopRemoteService :: (ProcessId -> Process ()) -> RemoteService -> Process ()
stopRemoteService askToStop service = do
  askToStop service.pid
  waitTimeout 30_000_000 service.launching >>= \case
    Just _  -> pure ()
    Nothing -> do
      Log.warn "Service did not stop in time" (service.name, service.pid)
      cancel service.launching

-- | Run the action with a service on a worker of its own (see
-- 'startRemoteService' and 'stopRemoteService'). If the service ends during the
-- action, 'RemoteServiceLost' is thrown to the action: a request to a service
-- that is gone would wait for ever.
withRemoteService
  :: String
  -> (Closure (Process ()) -> Job ())
  -> (SendPort ProcessId -> Closure (Process ()))
  -> (ProcessId -> Process ())
  -> (ProcessId -> Job a)
  -> Job a
withRemoteService name runOnWorker mkService askToStop use =
  bracket
    (startRemoteService name runOnWorker mkService)
    (lift . stopRemoteService askToStop) $ \service ->
      bracket (lift $ watch service) (lift . killAndWait) $ \_ -> use service.pid
  where
    watch service = do
      user <- liftIO myThreadId
      spawnLocal $ do
        result <- wait service.launching
        liftIO $ throwTo user $ MkRemoteServiceLost name $ "ended: " <> show result

-- | Kill the local process, and wait until it has ended.
killAndWait :: ProcessId -> Process ()
killAndWait pid = do
  ref <- monitor pid
  kill pid "no longer needed"
  receiveWait
    [matchIf (\(ProcessMonitorNotification ref' _ _) -> ref' == ref) (\_ -> pure ())]
