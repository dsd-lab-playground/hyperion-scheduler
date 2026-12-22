{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase            #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE RecordWildCards       #-}
{-# LANGUAGE StaticPointers        #-}

-- | WorkerPool creates one TWorker per CPU, for all nodes.
-- Each TWorker has its own log file, e.g. "exp-1-1.64.log"
-- For running computations on a TWorker, you have two options:
-- 1. Run closure on a new Hyperion worker (remoteRunOnNewWorker).
-- 2. Run closure on a ReusableWorker (remoteRunOnReusableWorker).
-- In both cases, output is redirected to TWorker.logPath
-- This allows us to reduce the total number of log files (one log per CPU).
--
-- important API:
-- - withWorkerPool :: [Node] -> (WorkerPool -> Job a) -> Job a
--   is a RAII function for creating a new WorkerPool.
--
-- - withWorkersFromPool:: WorkerPool -> WorkerAddr -> Int -> ([TWorker] -> Job a) -> Job a
--   is a RAII wrapper for marking a certain number of CPUs on a node as busy
--   and run computation on their TWorker's.
--
-- - remoteRunOnNewWorker :: TWorker -> Closure (Process a) -> Job a
--   Runs a closure on a new worker, logs are redirected to TWorker.logPath
--
-- - remoteRunOnReusableWorker :: TWorker -> Closure (Process a) -> Job a
--   Runs a closure on a ReusableWorker, logs are redirected to TWorker.logPath
--
-- - toReusableWorker :: TWorker -> Job ReusableWorker
--   lazy initialization of an underlying ReusableWorker
-- See RunTasks.hs for usage examples.
module Hyperion.Scheduler.WorkerPool where

import Control.Concurrent.MVar.Strict     (MVar, modifyMVar_, newMVar, putMVar,
                                           readMVar, takeMVar, tryPutMVar)
import Control.DeepSeq                    (NFData)
import Control.Distributed.Process.Async  qualified as Async
import Control.Monad                      (forM, replicateM, when)
import Control.Monad.Catch                (MonadMask, bracket, bracketOnError,
                                           finally, uninterruptibleMask)
import Control.Monad.Cont                 (ContT (..), evalContT)
import Control.Monad.Reader               (asks)
import Control.Monad.Trans                (MonadIO, lift, liftIO)
import Data.Binary
import Data.ByteString.Lazy               (ByteString)
import Data.Map.Strict                    (Map, (!))
import Data.Map.Strict                    qualified as Map
import Data.Set                           qualified as Set
import Data.Time.Clock                    (NominalDiffTime)
import Data.Typeable                      (Typeable)
import GHC.Clock                          (getMonotonicTimeNSec)
import Hyperion                           (Closure, Dict (..), Job, JobEnv (..),
                                           Process, ProgramInfo (..),
                                           Static (..), WorkerAddr, cAp)
import Hyperion.Log                       qualified as Log
import Hyperion.OsPath                    (OsPath, dropExtension, (<.>), (</>))
import Hyperion.OsString                  (OsString, fromString)
import Hyperion.Scheduler.ConcurrentQueue (ConcurrentQueue, flushQueue,
                                           newQueue, readQueue, writeQueue)
import Hyperion.Scheduler.FilePath        (getAddr)
import Hyperion.Scheduler.NodeSupervisor  (NodeSupervisor, runOnNodeSupervisor,
                                           withNodeSupervisor)
import Hyperion.Scheduler.RemoteUtil      (RemoteService (..), asyncLocalJob,
                                           spawnLocalJob, waitUntilEnded)
import Hyperion.Scheduler.ReusableWorker  (ReusableWorker (..),
                                           deleteReusableWorker,
                                           runOnReusableWorker,
                                           spawnRemoteReusableWorker)
import Hyperion.Scheduler.Types           (Node (..))
import Hyperion.Util                      (sanitizeFileString)

data WorkerCpuId = WorkerCpuId
  { addr  :: WorkerAddr
  , cpuId :: Int
  }
  deriving (Eq, Ord, Show)

-- WorkerCpuId (RemoteAddr "exp-1-56" 64) -> "exp-1-56.64"
workerCpuIdToString :: WorkerCpuId -> OsString
workerCpuIdToString (WorkerCpuId workerAddr wId) = getAddr workerAddr <> "." <> fromString (show wId)

-- TODO rename
data TWorker = TWorker
  { workerId          :: WorkerCpuId
  , logPath           :: OsPath
  -- ReusableWorker is lazily initialized.
  , reusableWorkerVar :: MVar (Maybe RemoteService)
  -- The node's supervisor, which launches this CPU's workers.
  , supervisor        :: NodeSupervisor
  }

newTWorker :: WorkerCpuId -> OsPath -> NodeSupervisor -> Job TWorker
newTWorker workerId logPath supervisor = do
  reusableWorkerVar <- liftIO $ newMVar Nothing
  return $ TWorker workerId logPath reusableWorkerVar supervisor

-- We need our own MVar functions to make it work for Job monad
modifyMVarMasked :: (MonadIO m, MonadMask m, NFData a) => MVar a -> (a -> m (a, b)) -> m b
modifyMVarMasked mVar go =
  bracketOnError acquire releaseOnError go' where
  acquire = liftIO $ takeMVar mVar
  releaseOnError = liftIO . tryPutMVar mVar
  go' x = do
    (x', res) <- go x
    liftIO $ putMVar mVar x'
    pure res

modifyMVarMasked_ :: (MonadIO m, MonadMask m, NFData a) => MVar a -> (a -> m a) -> m ()
modifyMVarMasked_ mVar go =
  modifyMVarMasked mVar $ \x -> do
    x' <- go x
    pure (x', ())

-- Lazy initialization for ReusableWorker
toReusableWorker :: TWorker -> Job ReusableWorker
toReusableWorker w =
  modifyMVarMasked w.reusableWorkerVar $ \mWorker -> do
    service <- maybe (spawnRemoteReusableWorker w.workerId.addr w.logPath) pure mWorker
    pure (Just service, ReusableWorker service.pid)

deleteTWorker :: TWorker -> Job ()
deleteTWorker w =
  modifyMVarMasked_ w.reusableWorkerVar $ \mWorker -> do
    case mWorker of
      Just worker -> lift $ deleteReusableWorker worker
      Nothing     -> pure ()
    pure Nothing

-- | Run a closure on a new worker process, launched by the node's supervisor.
remoteRunOnNewWorker
  :: (Typeable a, Static (Binary a))
  => TWorker -> Closure (Process a) -> Job a
remoteRunOnNewWorker w closure = lift $ decode <$>
  runOnNodeSupervisor w.supervisor w.workerId.cpuId
    (static encodeResult `cAp` closureDict `cAp` closure)

encodeResult :: Dict (Binary a) -> Process a -> Process ByteString
encodeResult Dict = fmap encode


remoteRunOnReusableWorker
  :: (Typeable a, Static (Binary a))
  => TWorker -> Closure (Process a) -> Job a
remoteRunOnReusableWorker w closure = do
  rw <- toReusableWorker w
  lift $ runOnReusableWorker rw closure

-- NodeWorkerPool

type TimeNanoSec = Word64

-- For pretty-printing
data Stats = Stats
  { numWorkers               :: !Int
  , realTime                 :: NominalDiffTime
  , averageBusyWorkers       :: Double
  , averageWorkerUtilization :: Double
  }
  deriving (Show)


data NodeWorkerPool = NodeWorkerPool
  { workerMap   :: Map WorkerCpuId TWorker
  , idleWorkers :: ConcurrentQueue WorkerCpuId
  -- Total CPU time for all finished jobs
  , cpuTimeVar  :: MVar TimeNanoSec
  }

getLogPath :: OsPath -> WorkerCpuId -> OsPath
getLogPath logDir wId = logDir </> wId' <.> "log" where
  -- Sanitize workerCpuId string (e.g. "exp-1-56.64") to guarantee that it can be used in OsPath
  -- TODO: check that different nodes have different paths?
  wId' = sanitizeFileString $ workerCpuIdToString wId

withNodeWorkerPool :: OsPath -> Node -> (NodeWorkerPool -> Job a) -> Job a
withNodeWorkerPool logDir node go =
  withNodeSupervisor node.address (map (getLogPath logDir) ids) $ \supervisor ->
    bracket (newNodeWorkerPool supervisor) deleteNodeWorkerPool go
  where
    ids = map (WorkerCpuId node.address) [0 .. node.cpus - 1]
    newNodeWorkerPool supervisor = do
      workers <- forM ids $ \w -> newTWorker w (getLogPath logDir w) supervisor
      liftIO $ do
        idleWorkers <- newQueue
        mapM_ (writeQueue idleWorkers) ids
        cpuTimeVar <- newMVar 0
        pure NodeWorkerPool { workerMap = Map.fromList (zip ids workers), .. }

-- | Stop the pool's workers. If this is interrupted, they are stopped all the
-- same, in the background.
deleteNodeWorkerPool :: NodeWorkerPool -> Job ()
deleteNodeWorkerPool pool = do
  idle <- fmap Set.fromList $ liftIO $ flushQueue pool.idleWorkers
  let
    allWorkers = Set.fromList $ Map.keys pool.workerMap
    busy = Set.difference allWorkers idle
  -- In a process of its own, which an interrupt here does not reach. Creating
  -- it must not be interrupted either.
  stopping <- uninterruptibleMask $ \restore -> spawnLocalJob $ restore stopWorkers
  when (not $ Set.null busy) $ do
    Log.warn "NodeWorkerPool shutdown: some workers are still busy" $
      Set.map workerCpuIdToString busy
  lift $ waitUntilEnded stopping
  where
    -- All at once: each can take up to 30 s if the node no longer answers.
    stopWorkers = do
      stops <- mapM (asyncLocalJob . deleteTWorker) $ Map.elems pool.workerMap
      lift $ mapM_ Async.wait stops


-- WorkerPool

newtype WorkerPool = WorkerPool
  { nodeMap :: Map WorkerAddr NodeWorkerPool }

withWorkerPool :: [Node] -> (WorkerPool -> Job a) -> Job a
withWorkerPool nodes go = do
  -- 'Log.getLogFile' is unset when logs go to stderr, e.g. under 'runJobLocal'.
  programLogDir <- asks ((.programLogDir) . jobProgramInfo)
  maybeLogFile <- Log.getLogFile
  let logDir = maybe (programLogDir </> "workers") dropExtension maybeLogFile
  startTime <- liftIO getMonotonicTimeNSec
  evalContT $ do
    nodePools <- forM nodes $ \node -> ContT $ withNodeWorkerPool logDir node
    let nodeMap = Map.fromList $ zip (map (.address) nodes) nodePools
    lift $ go (WorkerPool nodeMap) `finally` reportUse startTime nodePools
  where
  reportUse startTime nodePools = liftIO $ do
    endTime <- getMonotonicTimeNSec
    cpuTime <- sum <$> mapM (readMVar . (.cpuTimeVar)) nodePools
    printStats cpuTime startTime endTime

  printStats :: TimeNanoSec -> TimeNanoSec -> TimeNanoSec -> IO ()
  printStats cpuTime startTime endTime = do
    let
      numWorkers = sum $ map (.cpus) nodes
      realTime :: TimeNanoSec = endTime - startTime
      realTime' :: NominalDiffTime = (fromIntegral realTime) / 1e9
      averageBusyWorkers :: Double = (fromIntegral cpuTime) / (fromIntegral realTime)
      workerUtilization :: Double = averageBusyWorkers / (fromIntegral numWorkers)
    Log.info "Shutdown WorkerPool" $ Stats
      numWorkers realTime' averageBusyWorkers workerUtilization


-- RAII for taking one or more idle CPUs on a given node
withWorkersFromNodePool :: NodeWorkerPool -> Int -> ([TWorker] -> Job a) -> Job a
withWorkersFromNodePool pool numWorkers go
  | numWorkers < 0 = error $ "withWorkersFromNodePool invalid numWorkers=" <> show numWorkers
  | numWorkers == 0 = go []
  | otherwise = bracket acquire release go'
  where
    acquire = do
      workerIds <- replicateM numWorkers $ readQueue pool.idleWorkers
      let workers = Map.elems $ Map.restrictKeys pool.workerMap $ Set.fromList workerIds
      startTime <- liftIO getMonotonicTimeNSec
      return (startTime, workers)
    release (startTime, workers) = do
      endTime <- liftIO getMonotonicTimeNSec
      mapM_ (writeQueue pool.idleWorkers) $ map (.workerId) workers
      liftIO $ modifyMVar_ pool.cpuTimeVar $ \x -> pure $ x + (fromIntegral numWorkers * (endTime - startTime))
    go' (_, workers) = go workers

-- RAII for taking one or more idle CPUs on a given node
withWorkersFromPool:: WorkerPool -> WorkerAddr -> Int -> ([TWorker] -> Job a) -> Job a
withWorkersFromPool pool addr  = withWorkersFromNodePool $ pool.nodeMap ! addr
