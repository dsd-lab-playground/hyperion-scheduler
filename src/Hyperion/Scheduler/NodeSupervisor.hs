{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DerivingStrategies    #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase            #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE ScopedTypeVariables   #-}
{-# LANGUAGE StaticPointers        #-}

-- | A long-lived process on each node that runs task closures on worker
-- processes it launches itself, one fresh worker per task.
--
-- Launching a worker from the master costs the master's node controller
-- about 20 messages per task, among them several process deaths and the
-- death of the worker's node, and each death scans all links and monitors
-- of the master's node. Here the master only sends a request to the
-- supervisor and waits for its reply; worker launches, monitors and deaths
-- stay on the supervisor's node. Each CPU slot keeps a launched worker
-- ready, whose task receiver waits for one closure on a channel. The ready
-- workers' memory (20-40 MB each on Expanse) is not part of any task's
-- estimate.
--
-- The supervisor runs on 2 capabilities: on Expanse, 1 slowed short tasks
-- (~45 per second per node) by 8%, and 4 did not help more. A worker runs on
-- one capability, whatever the CPUs of its task: tasks use more CPUs only in
-- external programs, and each capability makes the worker's GC wait for one
-- more core. A task that wants parallel Haskell can call
-- 'setNumCapabilities' itself.
module Hyperion.Scheduler.NodeSupervisor
  ( NodeSupervisor
  , withNodeSupervisor
  , runOnNodeSupervisor
  , runOnCpus
  ) where

import Control.Concurrent              (forkIO, getNumCapabilities, myThreadId,
                                        rtsSupportsBoundThreads,
                                        setNumCapabilities, threadDelay,
                                        throwTo)
import Control.Concurrent.MVar         (MVar, newEmptyMVar, putMVar, takeMVar,
                                        tryPutMVar)
import Control.Concurrent.STM          (TVar, atomically, modifyTVar',
                                        newTVarIO, readTVar, readTVarIO)
import Control.Distributed.Process     (DidSpawn (..), MonitorRef, Process,
                                        ProcessId,
                                        ProcessMonitorNotification (..),
                                        SendPort, SendPortId, getSelfNode,
                                        getSelfPid, kill, liftIO, link, match,
                                        matchChan, matchIf, monitor, newChan,
                                        processNodeId, receiveChan,
                                        receiveTimeout, receiveWait, send,
                                        sendChan, sendPortId, sendPortProcessId,
                                        spawnAsync, spawnLocal, unClosure,
                                        unlink, unmonitor)
import Control.Exception               (Exception, SomeException)
import Control.Monad                   (forM, forM_, forever, join, replicateM_,
                                        void, when)
import Control.Monad.Catch             (bracket, onException, throwM, try)
import Control.Monad.Extra             (unlessM, whenM)
import Data.Aeson                      ((.=))
import Data.Binary                     (Binary, decode, encode)
import Data.ByteString.Lazy            (ByteString)
import Data.IntSet                     (IntSet)
import Data.IORef                      (IORef, modifyIORef', newIORef,
                                        readIORef, writeIORef)
import Data.Map.Strict                 (Map)
import Data.Map.Strict                 qualified as Map
import Data.Set                        (Set)
import Data.Set                        qualified as Set
import GHC.Clock                       (getMonotonicTime)
import GHC.Generics                    (Generic)
import Hyperion                        (Closure, Dict (..),
                                        HyperionStaticConfig (..), Job,
                                        Service (..), ServiceId, Static (..),
                                        WorkerAddr, WorkerLauncher (..), cAp,
                                        cPure, getWorkerStaticConfig,
                                        remoteEvalOnWorker, withWorker)
import Hyperion.CommandLine            (CommandLine (..))
import Hyperion.Config                 (timeForJobWorkerToConnect)
import Hyperion.Log                    qualified as Log
import Hyperion.OsPath                 (OsPath)
import Hyperion.OsString               (toString)
import Hyperion.Scheduler.CpuPlacement qualified as Placement
import Hyperion.Scheduler.RemoteUtil   (sendChanAndDisconnect,
                                        withRemoteService)
import Hyperion.Util                   (myExecutable, tryLogException)
import Hyperion.WorkerCommand          (WorkerArguments (..),
                                        hyperionWorkerCommand)
import System.CPUTime                  (getCPUTime)
import System.Environment              (getEnvironment)
import System.Exit                     (ExitCode (..))
import System.Process                  (CreateProcess (..), createProcess, proc,
                                        terminateProcess, waitForProcess)

-- | The master's handle on a node's supervisor.
newtype NodeSupervisor = NodeSupervisor ProcessId

type Reply = Either String ByteString

-- | A task's closure as the bytes that the worker decodes. The supervisor only
-- passes them on. A closure names every instance that its task needs, which makes
-- tens of kilobytes, and to decode and encode it on the way would cost the
-- supervisor more than all the rest that it does for a task.
newtype EncodedClosure = MkEncodedClosure ByteString
  deriving newtype (Binary)

encodeClosure :: Closure (Process ByteString) -> EncodedClosure
encodeClosure = MkEncodedClosure . encode

decodeClosure :: EncodedClosure -> Closure (Process ByteString)
decodeClosure (MkEncodedClosure bytes) = decode bytes

-- The master sends a width. The supervisor replaces it with the worker mask.
data TaskRequest placement = TaskRequest !placement EncodedClosure (SendPort Reply)
  deriving stock (Generic)
  deriving anyclass (Binary)

requestId :: TaskRequest placement -> SendPortId
requestId (TaskRequest _ _ replyPort) = sendPortId replyPort

-- | Sent by the supervisor to the slot running the request.
data CancelRequest = CancelRequest SendPortId
  deriving (Generic, Binary)

data SupervisorMessage
  = RunTask Int (TaskRequest Int)
  | CancelTask SendPortId
  | StopSupervisor
  deriving (Generic, Binary)

-- | Run the action with a supervisor on the node at the given address, with one
-- CPU slot per log path. It shuts its workers down when it stops.
withNodeSupervisor :: WorkerAddr -> [OsPath] -> (NodeSupervisor -> Job a) -> Job a
withNodeSupervisor addr logPaths go =
  withRemoteService ("NodeSupervisor on " <> show addr) (remoteEvalOnWorker addr)
    (\startupPort -> static supervisorMain `cAp` cPure logPaths `cAp` cPure startupPort)
    (`send` StopSupervisor)
    (go . NodeSupervisor)

-- | Run the closure on a fresh worker of the given CPU slot. Throws if the
-- closure throws or a process involved dies. If interrupted, the supervisor
-- stops the worker.
runOnNodeSupervisor
  :: NodeSupervisor -> Int -> Closure (Process ByteString)
  -> Process ByteString
runOnNodeSupervisor supervisor slot = runOnCpus supervisor slot 1

-- | Run a request on the CPUs reserved for it by the master.
runOnCpus
  :: NodeSupervisor -> Int -> Int -> Closure (Process ByteString)
  -> Process ByteString
runOnCpus (NodeSupervisor pid) slot width closure = do
  (replyPort, replies) <- newChan
  let request = TaskRequest width (encodeClosure closure) replyPort
  reply <- bracket (monitor pid) unmonitor $ \ref -> do
    send pid $ RunTask slot request
    receiveWait
      [ matchChan replies pure
      , matchIf (isDeathOf ref) $ \(ProcessMonitorNotification _ _ reason) ->
          pure $ Left $ "NodeSupervisor died: " <> show reason
      ]
    `onException` send pid (CancelTask (requestId request))
  let failed err = Log.throwError $
        "Task failed on slot " <> show slot <> " of " <> show pid <> ": " <> err
  either failed pure reply

-- * The supervisor

data SupervisorState = SupervisorState
  { -- | Requests being run, with their slot processes.
    running    :: TVar (Map SendPortId ProcessId)
    -- | Requests cancelled before a slot took them.
  , cancelled  :: TVar (Set SendPortId)
    -- | Waits of requests for a ready worker: (count, total s, max s).
  , readyWaits :: TVar (Int, Double, Double)
  , cpuPool    :: !(Maybe Placement.CpuPool)
  }

-- | Run the supervisor, with one CPU slot per log path (the log file of the
-- slot's workers).
supervisorMain :: [OsPath] -> SendPort ProcessId -> Process ()
supervisorMain logPaths startupPort = do
  -- In local mode the supervisor shares the master's process.
  selfNode <- getSelfNode
  let masterNode = processNodeId $ sendPortProcessId $ sendPortId startupPort
  when (selfNode /= masterNode) $ liftIO $ setCapabilities 2
  exe <- liftIO myExecutable
  staticConfig <- getWorkerStaticConfig
  logThreshold <- Log.getThreshold
  let
    -- Started like the workers that hyperion launches.
    workerCommand logFile service =
      hyperionWorkerCommand staticConfig.workerWrapper exe MkWorkerArguments
        { service = service, logFile = logFile, logThreshold = logThreshold }
  startTime <- liftIO getMonotonicTime
  pool <- liftIO (Placement.discover (length logPaths)) >>= \case
    Left reason -> Log.warn "CPU binding disabled" reason >> pure Nothing
    Right cpus -> Log.text "CPU binding enabled by memory domain" >> pure (Just cpus)
  running <- liftIO $ newTVarIO Map.empty
  cancelled <- liftIO $ newTVarIO Set.empty
  waitStats <- liftIO $ newTVarIO (0, 0, 0)
  let st = SupervisorState
        { running = running, cancelled = cancelled, readyWaits = waitStats, cpuPool = pool }
  slots <- forM logPaths $ \logFile -> do
    slotPid <- spawnLocal $ slotLoop st workerCommand logFile
    -- A slot that dies would leave its requests unanswered: die with it, so
    -- that the master notices.
    link slotPid
    pure slotPid
  let slotMap = Map.fromList (zip [0 ..] slots)
  -- The connection stays open, as 'sendChanAndDisconnect' needs it.
  getSelfPid >>= sendChan startupPort
  let
    loop = receiveWait [match handle]
    handle = \case
      RunTask slot request -> do
        case Map.lookup slot slotMap of
          Just slotPid -> send slotPid request
          Nothing      ->
            sendReply request (Left ("no such slot: " <> show slot))
        loop
      CancelTask rid -> do
        cancel st rid
        loop
      StopSupervisor -> do
        Log.text "Stopping NodeSupervisor"
        liftIO $ do
          wall <- subtract startTime <$> getMonotonicTime
          cpu <- (/ 1e12) . fromIntegral <$> getCPUTime
          caps <- getNumCapabilities
          (waits, waitSeconds, maxWaitSeconds) <- readTVarIO st.readyWaits
          Log.event "NodeSupervisor: Statistics"
            [ "wallSeconds"         .= wall
            , "cpuSeconds"          .= (cpu :: Double)
            , "capabilities"        .= caps
            , "readyWaits"          .= waits
            , "readyWaitSeconds"    .= waitSeconds
            , "maxReadyWaitSeconds" .= maxWaitSeconds
            ]
        forM_ slots unlink
        stopAll slots
        liftIO $ mapM_ Placement.checkReturned st.cpuPool
  loop

-- | Kill the processes and wait up to 10 s for them to exit.
stopAll :: [ProcessId] -> Process ()
stopAll pids = do
  refs <- forM pids $ \pid -> monitor pid <* kill pid "NodeSupervisor stopped"
  replicateM_ (length refs) $ receiveTimeout 10_000_000
    [match (\(ProcessMonitorNotification {}) -> pure ())]

cancel :: SupervisorState -> SendPortId -> Process ()
cancel st rid = do
  mSlotPid <- liftIO $ atomically $ do
    running <- readTVar st.running
    case Map.lookup rid running of
      Just slotPid -> pure (Just slotPid)
      Nothing -> do
        modifyTVar' st.cancelled (Set.insert rid)
        pure Nothing
  forM_ mSlotPid $ \slotPid -> send slotPid (CancelRequest rid)

sendReply :: TaskRequest placement -> Reply -> Process ()
sendReply (TaskRequest _ _ replyPort) = sendChanAndDisconnect replyPort

-- | A worker ready for one task: the channel its task receiver waits on,
-- and how to shut the worker down afterwards.
data ReadyWorker = ReadyWorker (SendPort WorkerTask) (IO ())

type WorkerTask = TaskRequest (Maybe IntSet)

-- | The command that starts a worker with the given log file for the service.
type WorkerCommand = OsPath -> Service -> CommandLine

-- | Run requests, one at a time, each on a fresh worker launched in advance.
slotLoop :: SupervisorState -> WorkerCommand -> OsPath -> Process ()
slotLoop st workerCommand logFile = do
  self <- getSelfPid
  hosts <- liftIO $ newIORef Set.empty
  let
    newHost = do
      readyVar <- liftIO newEmptyMVar
      pid <- spawnLocal $ hostWorker workerCommand logFile readyVar
      liftIO $ modifyIORef' hosts (Set.insert pid)
      pure (pid, readyVar)
    forgetHost pid = liftIO $ modifyIORef' hosts (Set.delete pid)
    -- Take the ready worker; if it failed to start, launch another.
    getWorker (pid, readyVar) attempts = do
      ready <- liftIO $ do
        t0 <- getMonotonicTime
        ready <- takeMVar readyVar
        t <- subtract t0 <$> getMonotonicTime
        atomically $ modifyTVar' st.readyWaits $
          \(n, total, mx) -> (n + 1, total + t, max mx t)
        pure ready
      case ready of
        Right worker -> pure (Right (pid, worker))
        Left err -> do
          forgetHost pid
          Log.warn "Worker failed to start" err
          if attempts > 1
            then newHost >>= \host -> getWorker host (attempts - 1 :: Int)
            else pure (Left err)
    takeRequest = receiveWait
      [ match $ \request -> do
          let rid = requestId request
          accepted <- liftIO $ atomically $ do
            wasCancelled <- Set.member rid <$> readTVar st.cancelled
            if wasCancelled
              then modifyTVar' st.cancelled (Set.delete rid) >> pure False
              else modifyTVar' st.running (Map.insert rid self) >> pure True
          if accepted then pure request else takeRequest
      -- For a request that has finished meanwhile.
      , match $ \(CancelRequest _) -> takeRequest
      ]
    finish request reply = do
      liftIO $ atomically $
        modifyTVar' st.running (Map.delete (requestId request))
      sendReply request reply
    -- Send the task to the worker and wait for its reply, its death, or a
    -- cancellation. Also returns the monitor if it is still active.
    runRequest request@(TaskRequest _ encodedClosure _) taskPort cpus = do
      ref <- monitor $ sendPortProcessId $ sendPortId taskPort
      (replyPort, replies) <- newChan
      sendChanAndDisconnect taskPort $ TaskRequest cpus encodedClosure replyPort
      receiveWait
        [ matchChan replies $ \reply -> pure (reply, Just ref)
        , matchIf (isDeathOf ref) $ \(ProcessMonitorNotification _ _ reason) ->
            pure (Left ("worker died: " <> show reason), Nothing)
        , matchIf (\(CancelRequest rid) -> rid == requestId request) $ \_ ->
            pure (Left "task cancelled", Just ref)
        ]
    loop ready = do
      request@(TaskRequest width _ _) <- takeRequest
      worker <- getWorker ready 3
      -- Launch the next worker now, so that the next task finds it ready.
      -- This cost running tasks nothing measurable on Expanse, while
      -- launching after the task made each task wait ~0.25 s for a worker.
      next <- newHost
      case worker of
        Left err -> finish request $ Left $ "cannot start a worker: " <> err
        Right (pid, ReadyWorker taskPort release) -> do
          let run = runRequest request taskPort
          (reply, activeMonitor) <- case st.cpuPool of
            Nothing   -> run Nothing
            Just pool -> Placement.withCpus pool width (run . Just)
          finish request reply
          mapM_ unmonitorAndFlush activeMonitor
          liftIO release
          forgetHost pid
      loop next
    -- Shut down the ready and the running worker.
    stopHosts = liftIO (readIORef hosts) >>= stopAll . Set.toList
  (newHost >>= loop) `onException` stopHosts

-- | Launch a worker, start its task receiver, pass the worker to the slot,
-- and shut it down when the slot releases it.
hostWorker :: WorkerCommand -> OsPath -> MVar (Either String ReadyWorker) -> Process ()
hostWorker workerCommand logFile readyVar = do
  starting <- liftIO $ newIORef Nothing
  released <- liftIO newEmptyMVar
  let
    useWorker workerNode _ = do
      (announcePort, announced) <- newChan
      spawnRef <- spawnAsync workerNode $
        static taskReceiver `cAp` cPure announcePort
      receiver <- receiveTimeout 300_000_000
        [ matchIf (\(DidSpawn ref _) -> ref == spawnRef) $
            \(DidSpawn _ pid) -> pure pid
        ]
        >>= maybe (Log.throwError "Task receiver was not spawned") pure
      -- Fail at once if the receiver dies before announcing itself, e.g. if
      -- its closure cannot be decoded.
      ref <- monitor receiver
      taskPort <- receiveTimeout 300_000_000
        [ matchChan announced pure
        , matchIf (isDeathOf ref) $ \(ProcessMonitorNotification _ _ reason) ->
            Log.throwError $ "Task receiver died: " <> show reason
        ]
        >>= maybe (Log.throwError "Task receiver did not start") pure
      unmonitorAndFlush ref
      liftIO $ do
        writeIORef starting Nothing
        putMVar readyVar $ Right $ ReadyWorker taskPort (putMVar released ())
        takeMVar released
  result <- try $ withWorker (slotLauncher workerCommand logFile starting) useWorker
  case result of
    Right () -> pure ()
    Left (e :: SomeException) ->
      void $ liftIO $ tryPutMVar readyVar $ Left $ show e

-- | Runs on a fresh worker: announce a channel, run the one task sent on it,
-- and reply.
taskReceiver :: SendPort (SendPort WorkerTask) -> Process ()
taskReceiver announcePort = do
  liftIO $ setCapabilities 1
  (taskPort, tasks) <- newChan
  sendChan announcePort taskPort
  TaskRequest cpus encodedClosure replyPort <- receiveChan tasks
  sendChan replyPort =<<
    tryLogException (do
      liftIO $ mapM_ Placement.bindWorker cpus
      join (unClosure (decodeClosure encodedClosure)))
  -- Do not exit until the worker shuts down: the slot monitors this process,
  -- and the notice of its exit could overtake the reply.
  liftIO $ forever $ threadDelay maxBound

-- | The non-threaded RTS has one capability and cannot change it.
setCapabilities :: Int -> IO ()
setCapabilities n = when rtsSupportsBoundThreads $ setNumCapabilities n

isDeathOf :: MonitorRef -> ProcessMonitorNotification -> Bool
isDeathOf ref (ProcessMonitorNotification ref' _ _) = ref' == ref

-- | Remove a monitor, and a notification that arrived before it was removed.
unmonitorAndFlush :: MonitorRef -> Process ()
unmonitorAndFlush ref = do
  unmonitor ref
  void $ receiveTimeout 0 [matchIf (isDeathOf ref) (const (pure ()))]

instance Static (Binary (SendPort (SendPort WorkerTask))) where
  closureDict = static Dict

-- | A worker process exited before it was ready.
data WorkerExited = WorkerExited ServiceId ExitCode
  deriving (Show, Exception)

-- | The environment with OpenBLAS limited to one thread. A program linked with
-- OpenBLAS otherwise starts a thread for each core of the node (up to 64) as soon
-- as it is loaded, also if it never computes with it, and these threads keep
-- cores busy for a while before they sleep. On a full Expanse node this cost
-- 0.4 s of CPU time for each process, and each task gets a new process.
--
-- This replaces a number of threads that the user has set for the job. A task
-- that computes with OpenBLAS on several CPUs must set the number itself: with
-- @openblas_set_num_threads@, or, for a program that it starts, in that program's
-- environment.
oneOpenBlasThread :: [(String, String)] -> [(String, String)]
oneOpenBlasThread environment =
  (variable, "1") : filter ((/= variable) . fst) environment
  where
    variable = "OPENBLAS_NUM_THREADS"

-- | Launches workers on this node. The 'IORef' holds the worker that is not
-- ready yet: if its process exits, the launch fails at once instead of
-- waiting for a timeout. A worker that dies later is noticed by the slot's
-- monitor.
slotLauncher
  :: WorkerCommand -> OsPath -> IORef (Maybe ServiceId) -> WorkerLauncher ServiceId
slotLauncher workerCommand slotLogFile starting = WorkerLauncher
  { withLaunchedWorker = \logFile service go -> do
      let command = workerCommand logFile service
      hostThread <- liftIO myThreadId
      let isStarting = (== Just service.serviceId) <$> readIORef starting
      liftIO $ writeIORef starting (Just service.serviceId)
      environment <- liftIO getEnvironment
      (_, _, _, handle) <- liftIO $ createProcess $
        (proc (toString command.executable) (map toString command.arguments))
          { env = Just $ oneOpenBlasThread environment }
      terminated <- liftIO $ newIORef False
      void $ liftIO $ forkIO $ waitForProcess handle >>= \case
        ExitSuccess -> pure ()
        exitCode -> unlessM (readIORef terminated) $ do
          Log.warn "Worker process failed" (service.serviceId, exitCode)
          whenM isStarting $
            throwTo hostThread (WorkerExited service.serviceId exitCode)
      -- A worker that never connected would retry for a while; stop it.
      go service.serviceId `onException` liftIO (whenM isStarting $ do
        writeIORef terminated True
        terminateProcess handle)
  , logPath           = const slotLogFile
  , connectionTimeout = Just timeForJobWorkerToConnect
  , onRemoteError     = \e _ -> throwM e
  , whileCancellable  = \_ _ use -> use
  , launchLogLevel    = Log.Debug
  }
