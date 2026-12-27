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
                                            SendPort, catchExit, exit,
                                            getSelfPid, kill, link,
                                            matchChan, matchIf,
                                            matchSTM, monitor, newChan,
                                            receiveTimeout, receiveWait,
                                            reconnectPort, sendChan, spawnLocal)
import Control.Distributed.Process.Async   (Async, async,
                                            cancel, task, wait, waitSTM,
                                            waitTimeout)
import Control.Distributed.Process.Closure (SerializableDict (..))
import Control.Exception                   (BlockedIndefinitelyOnMVar (..),
                                            Exception, SomeException,
                                            fromException, handle, throwTo)
import Control.Monad                       (when)
import Control.Monad.Catch                 (bracket, catch, catchIf,
                                            finally, mask, mask_,
                                            onException, throwM, try,
                                            uninterruptibleMask_)
import Control.Monad.IO.Class              (liftIO)
import Control.Monad.Reader                (ask, asks, runReaderT)
import Control.Monad.Trans                 (lift)
import Data.Binary                         (Binary)
import Data.Map.Strict                     qualified as Map
import Data.Maybe                          (isNothing)
import Data.Time.Clock                     (NominalDiffTime, UTCTime,
                                            diffUTCTime, getCurrentTime)
import Data.Typeable                       (Typeable)
import GHC.Generics                        (Generic)
import Hyperion                            (Dict (..), Job, JobEnv (..),
                                            Serializable, Static, cAp,
                                            closureDict)
import Hyperion.CallClosure                (call')
import Hyperion.Config                     (timeForJobWorkerToConnect)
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

-- | A local process failed: thrown to the one who started it, with the process and
-- its error.
data LocalProcessFailed = MkLocalProcessFailed !ProcessId !String
  deriving (Show, Exception)

-- | Run the Job in a new local process, and return at once, before the process
-- has begun. It ends if the caller does, or with 'endLinkedLocalJobs'. If the Job
-- fails, 'LocalProcessFailed' is thrown to the caller before the process ends, so
-- that a caller who waits for the end gets the failure.
spawnLinkedLocalJob :: Job () -> Job ProcessId
spawnLinkedLocalJob j = do
  jobEnv <- ask
  lift $ do
    caller <- getSelfPid
    callerThread <- liftIO myThreadId
    spawnLocal $ do
      link caller
      runReaderT j jobEnv `catchExit` (\_ NoLongerNeeded -> pure ())
        `catch` \(e :: SomeException) -> do
          self <- getSelfPid
          -- If the caller has ended, this does nothing. It must not be
          -- interrupted: when two processes that this one started fail together,
          -- the second failure would end this one before it has passed on the first.
          uninterruptibleMask_ $ liftIO $ throwTo callerThread $ MkLocalProcessFailed self $ show e

-- | Why 'endLinkedLocalJobs' ends a process.
data NoLongerNeeded = NoLongerNeeded
  deriving stock (Show, Generic)
  deriving anyclass (Binary)

-- | End processes that 'spawnLinkedLocalJob' started, and wait until they have
-- ended. What they throw from now on is ignored: it would replace the error that
-- made the caller end them. Another exception interrupts the wait: the processes
-- still end, but may not have ended yet.
endLinkedLocalJobs :: [ProcessId] -> Process ()
endLinkedLocalJobs pids = mask_ $ do
  -- Masked, so that an exception arrives only during the wait, where it is looked at.
  mapM_ (`exit` NoLongerNeeded) pids
  waitForAll
  where
    waitForAll = catchIf isOneOfThem (mapM_ waitUntilEnded pids) (const waitForAll)
    isOneOfThem (MkLocalProcessFailed pid _) = pid `elem` pids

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

toSerializableDict :: Typeable a => Closure (Dict (Serializable a) -> SerializableDict a)
toSerializableDict = static (\Dict -> SerializableDict)

closureSerializableDict :: (Typeable a, Static (Binary a)) => Closure (SerializableDict a)
closureSerializableDict = toSerializableDict `cAp` closureDict

callOnNode :: (Typeable a, Static (Binary a)) => NodeId -> Closure (Process a) -> Process a
callOnNode = call' closureSerializableDict

-- | Send the only message that this process will ever send on the given port,
-- and close the connection that it was sent over.
--
-- distributed-process opens a connection for each pair of a sending process and
-- a port on another node, and keeps it until the sending process ends. A process
-- that lasts for the whole run and sends to a new port for each task would
-- collect one connection per task, and each process that ends on its node goes
-- through all of the node's connections: with 40,000 of them this took 7 ms.
--
-- Only for a node to which another connection stays open. If this one is the
-- last, the socket closes with it, and a message that is sent around that moment
-- can be lost without an error. The node supervisor keeps such connections: to a
-- worker, the one of the process that launched it ('withWorker'), until the
-- worker is told to shut down; to the master, the one over which the supervisor
-- sent its process id when it started, for the whole run.
sendChanAndDisconnect :: Serializable a => SendPort a -> a -> Process ()
sendChanAndDisconnect port message = do
  sendChan port message
  -- Closes the connection. A new one would be opened only by another message.
  reconnectPort port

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
-- not connect in time, or has not done it within the given time.
startRemoteService
  :: NominalDiffTime
  -> String
  -> (Closure (Process ()) -> Job ())
  -> (SendPort ProcessId -> Closure (Process ()))
  -> Job RemoteService
startRemoteService startLimit name runOnWorker mkService = do
  (startupPort, startupReplies) <- lift newChan
  launching <- asyncLocalJob $ runOnWorker $ mkService startupPort
  let
    lost reason = Log.throw $ MkRemoteServiceLost name $ "did not start: " <> reason
    awaitStart = receiveTimeout (ceiling (1e6 * startLimit))
      [ matchChan startupReplies pure
      , matchSTM (waitSTM launching) (lost . show)
      ] >>= maybe (lost $ "nothing heard from it in " <> show startLimit) pure
  pid <- lift $ awaitStart `onException` cancel launching
  Log.info "Started" (name, pid)
  pure MkRemoteService{..}

-- | Ask the service to stop, as the given action does, and wait until its worker
-- has been told to shut down. A service that takes more than 30 s is left behind,
-- and so is one whose stop is interrupted, for example by the loss of another.
stopRemoteService :: (ProcessId -> Process ()) -> RemoteService -> Process ()
stopRemoteService askToStop service =
  askAndWait `finally` cancel service.launching
  where
    askAndWait = do
      askToStop service.pid
      stopped <- waitTimeout 30_000_000 service.launching
      when (isNothing stopped) $
        Log.warn "Service did not stop in time" (service.name, service.pid)

-- | Run the action with a service on a worker of its own (see
-- 'startRemoteService' and 'stopRemoteService'). If the service ends during the
-- action, 'RemoteServiceLost' is thrown to the action: a request to a service
-- that is gone would wait for ever. With services inside each other, the outer
-- ones are watched while the inner ones stop, so a loss then is an error too. It
-- can take the place of an earlier error; both are in the log.
withRemoteService
  :: String
  -> (Closure (Process ()) -> Job ())
  -> (SendPort ProcessId -> Closure (Process ()))
  -> (ProcessId -> Process ())
  -> (ProcessId -> Job a)
  -> Job a
withRemoteService = withRemoteServiceWithin timeForServiceToStart

-- | For the service's worker to connect, and as much again for the service to
-- start on it.
timeForServiceToStart :: NominalDiffTime
timeForServiceToStart = 2 * timeForJobWorkerToConnect

-- | 'withRemoteService', with the time that the service has to start.
withRemoteServiceWithin
  :: NominalDiffTime
  -> String
  -> (Closure (Process ()) -> Job ())
  -> (SendPort ProcessId -> Closure (Process ()))
  -> (ProcessId -> Process ())
  -> (ProcessId -> Job a)
  -> Job a
withRemoteServiceWithin startLimit name runOnWorker mkService askToStop use =
  bracket
    (startRemoteService startLimit name runOnWorker mkService)
    (lift . stopRemoteService askToStop) $ \service ->
      bracket (lift $ watch service) (lift . killAndWait) $ \_ -> use service.pid
  where
    watch service = do
      user <- liftIO myThreadId
      spawnLocal $ do
        result <- wait service.launching
        let lost = MkRemoteServiceLost name $ "ended: " <> show result
        Log.err lost
        liftIO $ throwTo user lost

-- | Do a part of a service's work, such as answering a request, in a process of
-- its own. If that fails, the service ends: whoever waits for the answer would
-- wait for ever, but 'withRemoteService' tells of a lost service.
spawnForService :: ProcessId -> Process () -> Process ProcessId
spawnForService servicePid work = spawnLocal $
  work `catch` \(e :: SomeException) -> kill servicePid $ "a part of its work failed: " <> show e

-- | Kill the local process, and wait until it has ended.
killAndWait :: ProcessId -> Process ()
killAndWait pid = do
  kill pid "no longer needed"
  waitUntilEnded pid

-- | Wait until the process has ended.
waitUntilEnded :: ProcessId -> Process ()
waitUntilEnded pid = do
  ref <- monitor pid
  receiveWait
    [matchIf (\(ProcessMonitorNotification ref' _ _) -> ref' == ref) (\_ -> pure ())]
