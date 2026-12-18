{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE StaticPointers        #-}

module Hyperion.Scheduler.RunTasks
( runTasks
, runTasksUntil
, RunResult (..)
, runResultRecords
, TaskRecords
, wroteGlobalOutput
, runTasksWithStats
, SchedulerStats (..)
, TimerStats (..)
, Sample (..)
, buildCleanupDependenciesMap
)
where

import Control.Applicative                          ((<|>))
import Control.Concurrent                           (forkIO, killThread,
                                                     threadDelay)
import Control.Concurrent.STM                       (TVar, atomically, retry,
                                                     newTVarIO, readTVar,
                                                     writeTVar)
import Control.Concurrent.Utils                     (Lock, mkExclusiveLock,
                                                     withLock)
import Control.DeepSeq                              (force)
import Control.Distributed.Process                  (getSelfPid)
import Control.Distributed.Process.Internal.Types   (LocalProcess (processNode))
import Control.Distributed.Process.Async            (Async)
import Control.Distributed.Process.Async            qualified as Async
import Control.Exception                            (evaluate)
import Control.Monad                                (foldM, forM, forM_, forever,
                                                     unless, void, when)
import Control.Monad.Catch                          (Handler (..), bracket,
                                                     catches, onException)
import Control.Monad.IO.Class                       (liftIO)
import Control.Monad.Reader                         (asks, lift)
import Control.Monad.Writer                         (Writer, runWriter, tell)
import Data.IORef                                   (IORef, atomicModifyIORef', atomicWriteIORef, modifyIORef',
                                                     newIORef, readIORef)
import Data.List.Extra                              (nubOrd, partition)
import Data.List.NonEmpty                           (NonEmpty (..))
import Data.List.NonEmpty                           qualified as NonEmpty
import Data.Map.Strict                              (Map, (!?))
import Data.Map.Strict                              qualified as Map
import Data.Maybe                                   (catMaybes, fromMaybe,
                                                     isJust, isNothing,
                                                     listToMaybe)
import Data.Set                                     (Set)
import Data.Set                                     qualified as Set
import Data.Text                                    (Text)
import Data.Time.Clock                              (UTCTime, addUTCTime,
                                                     diffUTCTime,
                                                     getCurrentTime)
import GHC.Clock                                    (getMonotonicTimeNSec)
import Hyperion                                     (Job, Process, RemoteError,
                                                     WorkerAddr)
import Hyperion.Log                                 qualified as Log
import Hyperion.OsPath                              (OsPath, dropExtension, (</>))
import Hyperion.OsString                            (fromString)
import Hyperion.Util.EncodeFile                     (encodeJsonFileAtomic)
import System.Directory.OsPath                      (createDirectoryIfMissing)
import System.Environment                           (lookupEnv)
import System.IO.Unsafe                             (unsafePerformIO)
import Hyperion.Scheduler.ConcurrentQueue           (ConcurrentQueue,
                                                     flushQueue, newQueue,
                                                     readAndFlushQueue,
                                                     readQueue, writeListQueue,
                                                     writeQueue)
import Hyperion.Scheduler.Config                    (Config (..))
import Hyperion.Scheduler.FilePath                  (ClusterFilePath (..),
                                                     VirtualFilePath (..),
                                                     isNodeLocal,
                                                     toClusterFilePath)
import Hyperion.Scheduler.FileService               (FileService, Response (..),
                                                     decrementActiveFileUsages,
                                                     deleteFilesFromHolders,
                                                     deleteGlobalFiles,
                                                     fetchFilesToNode,
                                                     fileServiceProcesses,
                                                     registerFilesOnNode,
                                                     reserveFilesAndIncrementUsagesOnNode,
                                                     reserveFilesOnNode,
                                                     withFileService)
import Hyperion.Scheduler.RemoteUtil                (AsyncFailedException (..),
                                                     asyncLinkedLocalJob,
                                                     spawnLinkedLocalJob,
                                                     awaitProcessesEnd,
                                                     getJobNodes,
                                                     getWorkerConnectSeconds,
                                                     labelMyThread, runUntil,
                                                     throwOnAsyncFailed,
                                                     withServiceWatch,
                                                     withWorkerConnectLimit)
import Hyperion.Scheduler.RunTasks.NodeStatus       (NodeStatus)
import Hyperion.Scheduler.RunTasks.NodeStatus       qualified as NodeStatus
import Hyperion.Scheduler.RunTasks.ProgressMap      (ProgressMap)
import Hyperion.Scheduler.RunTasks.ProgressMap      qualified as ProgressMap
import Hyperion.Scheduler.RunTasks.RemoteRunTask    (RemoteRunTaskResult (..),
                                                     remoteRunTask)
import Hyperion.Scheduler.RunTasks.Report           (reportAfterRun,
                                                     reportBeforeRun)
import Hyperion.Scheduler.RunTasks.SchedulerStats   (Instruments (..),
                                                     Sample (..),
                                                     SchedulerStats (..),
                                                     TimerStats (..),
                                                     countEvent, getSeconds,
                                                     incrGauge, newInstruments,
                                                     readGauge, readTimers,
                                                     recordTime,
                                                     takeNodeSample, takeRuntimeSample, timed,
                                                     withGauge)
import Hyperion.Scheduler.RunTasks.Shared           (Shared (..), newShared,
                                                     readShared)
import Hyperion.Scheduler.RunTasks.Shared           qualified as Shared
import Hyperion.Scheduler.RunTasks.TaskDistribution (CPUAllocation,
                                                     allocateCpusToTasks,
                                                     describeStalledTask,
                                                     describeTasksExceedingNodeCpus,
                                                     distributeTasksToNodesWithScores,
                                                     tasksExceedingNodeCpus)
import Hyperion.Scheduler.RunTasks.TaskPriority     (TaskPriority,
                                                     mkTaskPriorityHelper,
                                                     taskPriority)
import Hyperion.Scheduler.RunTasks.TChangeNotifier  (TChangeNotifier,
                                                     newChangeNotifierIO,
                                                     notifyChangeM,
                                                     runWithRetry)
import Hyperion.Scheduler.StatKey                   (SizedTaskFile (..),
                                                     TaskFile (..))
import Hyperion.Scheduler.Stats                     (TaskRecord (..),
                                                     outputFileSizes,
                                                     taskEstimatesAt)
import Hyperion.Scheduler.Task                      (EstimatedTask,
                                                     EstimatedTaskMap,
                                                     IsTask (..), RunStage (..),
                                                     ResourceEstimates (..),
                                                     TaskEstimation (..),
                                                     TaskMap, TaskShape (..),
                                                     estimatedTasks,
                                                     originalTask,
                                                     taskEstimation,
                                                     taskInputPaths, taskInputs,
                                                     taskMemoryCapped,
                                                     taskOutputPaths,
                                                     taskOutputs,
                                                     taskResourceEstimates,
                                                     taskStatKey,
                                                     validateNodeLocalInputs,
                                                     withMemoryEstimate)
import Hyperion.Scheduler.TaskGraph                 (TaskGraph)
import Hyperion.Scheduler.TaskGraph                 qualified as TaskGraph
import Hyperion.Scheduler.TPrioQueue                (TPrioQueue)
import Hyperion.Scheduler.TPrioQueue                qualified as TPrioQueue
import Hyperion.Scheduler.Types                     (Estimate (..),
                                                     FileSize (..),
                                                     MemorySize (..), Node (..),
                                                     NumCPUs,
                                                     schedulingEstimate)
import Hyperion.Scheduler.WorkerPool                (TWorker (workerId),
                                                     WorkerPool,
                                                     toReusableWorker,
                                                     withWorkerPool,
                                                     withWorkersFromPool,
                                                     workerCpuIdToString,
                                                     workerPoolProcesses)

-- Each task info has input and output files stored as VirtualFilePath's, i.e. global paths like /expanse/lustre/path/to/task.output
-- In fact, tasks will write their output either to that location (GlobalFilePath), or to a Local storage (NodeLocalFilePath), depending on Scheduler storage policy.
-- Scheduler will store this mapping in a FilePathResolveMap.
-- TODO: use e.g. use Control.Concurrent.Map from https://hackage.haskell.org/package/ctrie-0.2 instead of Shared IO (Map...)?
type FilePathResolveMap = Map VirtualFilePath ClusterFilePath
type FileSizeMap = Map VirtualFilePath FileSize

-- `StallingAt task` means that node is idle
-- but cannot dequeue the task from taskQueue
-- e.g. because local storage is running out of space.
data IsNodeStalling a = NotStalling | StallingAt a
  deriving (Eq, Ord)

-- If all nodes are stalling at the same task (the first task in the taskQueue), then we cannot progress:
-- that task is returned.
-- NB: if some node reports `StallingAt somePreviousTask`, then it is not global stalling yet.
-- globalStallingAt returns Nothing in this case.
globalStallingAt :: Ord a => [IsNodeStalling a] -> Maybe a
globalStallingAt statuses = case nubOrd statuses of
  [StallingAt t] -> Just t
  _              -> Nothing

-- | Handle tasks for a single node. When the NodeStatus in
-- 'nodeStatusVar' changes, dequeue as many tasks as will fit given
-- memory and CPU constraints, and run them on the node, updating
-- NodeStatus to account for the new tasks.
--
-- Should we do this atomically?  Well let's imagine that the
-- NodeStatus changes while we are dequeuing tasks. Then we should
-- just dequeue more tasks. We update the NodeStatus when we start the
-- tasks. So, no. We do not need to do things atomically.
runNodeLoop
  :: forall a . IsTask a
  => Config
  -> Instruments
  -> Node
  -> FileService
  -> WorkerPool
  -> Shared IO NodeStatus
  -> TVar (IsNodeStalling (EstimatedTask a))
  -> TPrioQueue TaskPriority (EstimatedTask a)
  -> TChangeNotifier
  -> Lock
  -> Shared IO FileSizeMap
  -> Shared IO FilePathResolveMap
  -> Shared IO (Map VirtualFilePath (Set WorkerAddr))
  -> ConcurrentQueue (EstimatedTask a)
  -> ConcurrentQueue (TaskRecord (EstimatedTask a))
  -> CPUAllocation (EstimatedTask a)
  -> Job ()
runNodeLoop
  config
  instruments
  node
  fileService
  workerPool
  nodeStatusVar
  isNodeStallingVar
  taskQueue
  taskQueueNotifier
  taskQueueLock
  fileSizeMapVar
  pathResolveMapVar
  holdersVar
  finishedTaskQueue
  taskRecordQueue
  initialAllocation = do

  labelMyThread $ "scheduler: runNodeLoop " <> show node.address
  forM_ (Map.keys initialAllocation) $ \task -> do
     (response, localFileSizes) <- lift $ reserveLocalTaskFiles task
     case response of
      ReserveSuccess -> pure ()
      _ -> Log.throwError $
        "Failed to reserve local disk space for a task from initial allocation: " <> show
          ( response
          , node
          , taskTag task
          , taskOutputPaths task
          , localFileSizes
          )

  runRemoteTasks initialAllocation
  forever getAndRunTasks

  where
    timers = instruments.timers

    reserveLocalTaskFiles
      :: EstimatedTask a -> Process (Response, Map VirtualFilePath FileSize)
    reserveLocalTaskFiles = reserveLocalTaskFilesWith (\localFileSizes -> reserveFilesOnNode fileService localFileSizes node.address)

    -- (bootstrap-compute #1705) A dispatch reserves the task's files and, if that succeeds, marks its inputs as used, in
    -- one request to this node's file manager (it was two, one after the other: "dequeue.reserveFiles" and
    -- "dequeue.incrementUsages"; now timed together as "dequeue.reserveAndUse"). Marking the inputs at dispatch, before
    -- the next dispatch's reservation, keeps that reservation from deleting them (see 'dequeueHead').
    reserveAndUseLocalTaskFiles
      :: EstimatedTask a -> Process (Response, Map VirtualFilePath FileSize)
    reserveAndUseLocalTaskFiles t = reserveLocalTaskFilesWith
      (\localFileSizes -> reserveFilesAndIncrementUsagesOnNode fileService localFileSizes (taskInputPaths t) node.address) t

    reserveLocalTaskFilesWith
      :: (Map VirtualFilePath FileSize -> Process Response)
      -> EstimatedTask a -> Process (Response, Map VirtualFilePath FileSize)
    reserveLocalTaskFilesWith request t = do
      let localFiles = Set.filter (isNodeLocal config) $ Set.union (taskInputPaths t) (taskOutputPaths t)
      localFileSizes <- liftIO $ Shared.withRead fileSizeMapVar $ flip Map.restrictKeys localFiles
      response <- request localFileSizes
      -- (#1497) this node now holds, or will hold, these paths: 'cleanupLoop' deletes each path only on its holders
      case response of
        ReserveSuccess -> liftIO $ Shared.withWrite_ holdersVar $
          Map.unionWith Set.union (Map.fromSet (const (Set.singleton node.address)) localFiles)
        _ -> pure ()
      return (response, localFileSizes)

    -- Try to take the first element of the taskQueue.
    -- In case of failure (no tasks available, or node does not have enough free CPUs, memory or local disk space),
    -- wait and retry when notified by taskQueueNotifier
    -- (i.e. when either other tasks have finished, or other nodes have taken things from the taskQueue).
    -- Finally, return that first element.
    blockUntilNewTask :: Job (EstimatedTask a)
    blockUntilNewTask = runWithRetry taskQueueNotifier $ do
      status <- liftIO $ readShared nodeStatusVar
      let
        freeMem  = node.memory - status.memoryInUse
        freeCpus = node.cpus   - status.cpusInUse
      if freeCpus > 0 then do
        (maybeTask, mNextTaskInQueue) <- dequeueTask freeMem freeCpus

        -- Node is stalling if it is empty and cannot take the next task from taskQueue
        liftIO $ atomically $ writeTVar isNodeStallingVar $
          if status == NodeStatus.empty && isNothing maybeTask then
            case mNextTaskInQueue of
              Just t  -> StallingAt t
              Nothing -> NotStalling
          else
            NotStalling

        return maybeTask
      -- Optimize for the case (freeCpus == 0), avoid extra synchronization in dequeueTask
      else do
        countEvent timers "nodeLoop.attempt.noFreeCpus"
        liftIO $ atomically $ writeTVar isNodeStallingVar NotStalling
        return Nothing

    checkChangeActiveUsagesResponse :: Response -> Process ()
    checkChangeActiveUsagesResponse r = case r of
      ChangeActiveUsagesSuccess -> return ()
      _ -> Log.throwError $ "Failed to change active file usages: " ++ show r

    -- Remove a task from the taskQueue if it has memory less than freeMem
    -- and try to reserve space for input/output files on the local storage.
    -- In case of success, returns (read taskQueue, tryPeek taskQueue)
    -- In case of failure (taskQueue is empty or the tasks are too big),
    --   returns (Nothing, tryPeek taskQueue)
    -- NB: we return the second element (the first remaining task in taskQueue) here
    --     instead of calling `tryPeek taskQueue` later
    --     to ensure `atomic` behaviour guarded by taskQueueLock.
    --     This ensures that the correct task is passed to isNodeStallingVar.
    dequeueTask
      :: MemorySize -> NumCPUs
      -> Job (Maybe (EstimatedTask a), Maybe (EstimatedTask a))
    dequeueTask freeMem freeCpus = lift $ do
          -- A node whose last reservation failed dispatches as before, under the lock and with no delayed notification,
          -- until one succeeds. Under disk pressure the scheduler then behaves as it always did, and a true stall is
          -- reported: in #1066's T1, at budgets too small for the map, the old path stalled with the
          -- error after 6,054 dispatches, and claim mode, retrying, reached the same 6,055 and ran on to its deadline.
          -- Also: a task out of the queue for its reservation can't then be passed by other nodes while the disks are full.
          tight <- liftIO $ Set.member node.address <$> readIORef labTightNodes
          if tight
            then countEvent timers "dequeue.claim.tightLocked" >> dequeueUnderLock freeMem freeCpus
            else dequeueClaim freeMem freeCpus

    dequeueUnderLock
      :: MemorySize -> NumCPUs
      -> Process (Maybe (EstimatedTask a), Maybe (EstimatedTask a))
    dequeueUnderLock freeMem freeCpus = do
      requested <- getSeconds
      withLock taskQueueLock $ do
        acquired <- getSeconds
        recordTime timers "dequeue.lockWait" (acquired - requested)
        (outcome, result) <- dequeueLocked freeMem freeCpus
        released <- getSeconds
        recordTime timers ("dequeue.lockHold." <> outcome) (released - acquired)
        setTight (outcome == "noDiskSpace") (outcome == "dispatched")
        pure result

    -- lab (#1066): mark this node tight after a failed reservation, clear it after a successful one.
    setTight :: Bool -> Bool -> Process ()
    setTight failedNow succeededNow
      | failedNow    = liftIO $ atomicModifyIORef' labTightNodes (\s -> (Set.insert node.address s, ()))
      | succeededNow = liftIO $ atomicModifyIORef' labTightNodes (\s -> (Set.delete node.address s, ()))
      | otherwise    = pure ()

    -- (bootstrap-compute #1066, #1497) The head is chosen and taken off the queue under 'taskQueueLock', and its files
    -- are reserved, and its inputs marked as used, after the lock is released. Both are calls to this node's own file
    -- manager, which only this node loop makes for a dispatch, so on this node they come in the same order as before;
    -- they took 34 and 24 ms a dispatch on 6 nodes at O(2) nmax 10 (#1497) and 119 and 65 ms at Ising+T n30 (#1064), and
    -- under the lock they made it the ceiling on dispatch. If the reservation fails, the task goes back into the queue
    -- (under the lock). As in 'dequeueHead', only a dispatch notifies at once; a task given back notifies a second
    -- later, and only if another node looked meanwhile. While its reservation is in flight the task is in no queue, so
    -- another node may take the task behind it. A node whose last reservation failed dispatches with 'dequeueHead' under
    -- the lock until one succeeds. Lock holds are timed as "dequeue.lockHold.claimed", "doesNotFit", "queueEmpty"; a
    -- task given back counts "dequeue.claim.returned".
    dequeueClaim
      :: MemorySize -> NumCPUs
      -> Process (Maybe (EstimatedTask a), Maybe (EstimatedTask a))
    dequeueClaim freeMem freeCpus = attempt (1 :: Int) []
      where
        attempt left failed = do
          requested <- getSeconds
          (looks, (_, picked)) <- withLock taskQueueLock $ do
            acquired <- getSeconds
            recordTime timers "dequeue.lockWait" (acquired - requested)
            n <- liftIO $ modifyIORef' labClaimLooks (+ 1) >> readIORef labClaimLooks
            r <- claimLocked failed
            released <- getSeconds
            recordTime timers ("dequeue.lockHold." <> fst r) (released - acquired)
            pure (n, r)
          case picked of
            Left headTask -> pure (Nothing, headTask)
            Right (t, _, headTask) -> do
              (response, localFileSizes) <- timed timers "dequeue.reserveAndUse" $ reserveAndUseLocalTaskFiles t
              case response of
                ReserveSuccess -> do
                  notifyChangeM taskQueueNotifier
                  setTight False True
                  countEvent timers "dequeue.claim.dispatched"
                  next <- liftIO $ atomically $ TPrioQueue.tryPeek taskQueue
                  pure (Just t, next)
                ReserveLimitExceeded _ _ -> do
                  Log.text $ "WARN: Cannot dequeue task, waiting until more local storage space becomes available: " <> Log.showText
                    (response, node.address, taskTag t, listToMaybe $ Map.toAscList localFileSizes)
                  othersLooked <- withLock taskQueueLock $ do
                    TPrioQueue.write taskQueue t
                    (> looks) <$> liftIO (readIORef labClaimLooks)
                  countEvent timers "dequeue.claim.returned"
                  setTight True False
                  -- No notification now: a failed reservation changes nothing for this node, and an immediate one would wake it
                  -- (and every waiting node) to try the same head again at once. Nodes that looked while the task was out of the
                  -- queue may be able to take it, so they get one notification a second later.
                  -- At most one such notification is pending at a time: each wakes every waiting node, and each of those
                  -- that fails would otherwise schedule another (#1066's T1 at 7 GB: 41,874 failed reservations in 10 min).
                  when othersLooked $ do
                    first <- liftIO $ atomicModifyIORef' labReturnNotifyPending (\p -> (True, not p))
                    when first $ do
                      countEvent timers "dequeue.claim.returnedLater"
                      _ <- liftIO $ forkIO $ do
                        threadDelay labReturnNotifyMicros
                        atomicWriteIORef labReturnNotifyPending False
                        notifyChangeM taskQueueNotifier
                      pure ()
                  if left > 1
                    then attempt (left - 1) (t : failed)
                    else pure (Nothing, Just (fromMaybe t headTask))
                _ -> Log.throwError $ "Failed to reserve space for task files: " ++ show (response, localFileSizes)

        fits t = taskMemoryCapped node.memory t <= freeMem && taskMinThreads InProgressRun t <= freeCpus

        claimLocked failed = do
          mHead <- liftIO $ atomically $ TPrioQueue.tryPeek taskQueue
          case mHead of
            Nothing -> pure ("queueEmpty", Left Nothing)
            Just h
              | fits h && h `notElem` failed -> claim h 0 h
              | otherwise -> pure ("doesNotFit", Left (Just h))

        claim t pos h = do
          mTaken <- liftIO $ atomically $ TPrioQueue.removeFirstWhere (pos + 1) (== t) taskQueue
          case mTaken of
            Just taken -> pure ("claimed", Right (taken, pos, Just h))
            Nothing -> Log.throwError $
              "Non-atomic dequeueTask: the chosen task left the queue without taskQueueLock: "
              ++ show (taskTag t, taskOutputPaths t)

    -- The body of 'dequeueTask', run under 'taskQueueLock'. Also returns
    -- the outcome, to name the lock hold timer.
    dequeueLocked
      :: MemorySize -> NumCPUs
      -> Process (Text, (Maybe (EstimatedTask a), Maybe (EstimatedTask a)))
    dequeueLocked = dequeueHead

    -- The scheduler's own rule: only the head of the queue is considered.
    dequeueHead
      :: MemorySize -> NumCPUs
      -> Process (Text, (Maybe (EstimatedTask a), Maybe (EstimatedTask a)))
    dequeueHead freeMem freeCpus = do
      maybeTask <- liftIO $ atomically $ TPrioQueue.tryPeek taskQueue
      case maybeTask of
        Just t -> do
          if (taskMemoryCapped node.memory t <= freeMem && taskMinThreads InProgressRun t <= freeCpus) then do
            -- The input files are marked as used in the same request, so they won't be deleted until the task finishes.
            -- NB: this should be done now (and not in remoteRunAndUpdateNodeStatus before/after fetching)
            -- to ensure that the Reserve request from the next `dequeueTask` will not try to delete these files.
            (response, localFileSizes) <- timed timers "dequeue.reserveAndUse" $ reserveAndUseLocalTaskFiles t
            case response of
              ReserveSuccess -> do
                (newTask, mNextTaskInQueue) <- liftIO $ atomically $ do
                  liftA2 (,) (TPrioQueue.read taskQueue) (TPrioQueue.tryPeek taskQueue)
                notifyChangeM taskQueueNotifier
                if (newTask /= t) then do
                  let taskInfo' task = (taskTag task, taskOutputPaths task)
                  Log.throwError $
                    "Non-atomic dequeueTask: someone else modified taskQueue without taking taskQueueLock! (peekTask,readTask): "
                    ++ show (taskInfo' t, taskInfo' newTask)
                else
                  return ("dispatched", (Just newTask, mNextTaskInQueue))
              ReserveLimitExceeded _ _ -> do
                -- TODO: if all CPUs are free, shall we try to run the next task? Makes sense if it would help with cleanup.
                -- TODO: if all CPUs on all nodes are free, we should definitely do something. Either take another task or throw error and exit.
                Log.text $ "WARN: Cannot dequeue task, waiting until more local storage space becomes available: " <> Log.showText
                  -- TODO: we print only one of the files to make logs more compact
                  (response, node.address, taskTag t, listToMaybe $ Map.toAscList localFileSizes)
                pure ("noDiskSpace", (Nothing, maybeTask))
              _ -> Log.throwError $ "Failed to reserve space for task files: " ++ show (response, localFileSizes)
          else
            pure ("doesNotFit", (Nothing, maybeTask))
        Nothing -> pure ("queueEmpty", (Nothing, maybeTask))

    -- Grow newTasks by repeatedly dequeueing from the taskQueue until
    -- we have no more free cpus or memory. This operation is not
    -- atomic, so it could happen that the NodeStatus is updated by
    -- other threads while 'getMoreTasks' is running. This could
    -- potentially allow us to get even more tasks, so it is a good
    -- thing.
    getMoreTasks
      :: NonEmpty (EstimatedTask a) -> Job (NonEmpty (EstimatedTask a))
    getMoreTasks newTasks = do
      status <- liftIO $ readShared nodeStatusVar
      let
        freeMem  = node.memory - status.memoryInUse - sum (fmap (taskMemoryCapped node.memory) newTasks)
        freeCpus = node.cpus   - status.cpusInUse   - sum (fmap (taskMinThreads InProgressRun) newTasks)
      maybeTask <-
        if freeCpus > 0 then
          fst <$> dequeueTask freeMem freeCpus
        -- Optimize for the case (freeCpus == 0), avoid extra synchronization in dequeueTask
        else
          pure Nothing

      case maybeTask of
        Just t  -> getMoreTasks (NonEmpty.cons t newTasks)
        Nothing -> pure newTasks

    -- Block until there are available CPUs and the first task in the
    -- queue can fit in memory. When those conditions are met, dequeue
    -- all the tasks that can fit on the available resources.
    getNewTasks :: Job (NonEmpty (EstimatedTask a))
    getNewTasks = do
      newTask <- timed timers "nodeLoop.blockUntilNewTask" blockUntilNewTask
      timed timers "nodeLoop.getMoreTasks" $ getMoreTasks (NonEmpty.singleton newTask)

    runRemoteTasks :: CPUAllocation (EstimatedTask a) -> Job ()
    runRemoteTasks allocation = do
      let
        allocList = Map.toList allocation
        -- (#1703) without waiting for the task's process to start; a failure is thrown to this node loop as before
        spawnTask queued alloc = spawnLinkedLocalJob $ do
          -- (#1807) from the loop's start of spawning the batch to this task's own thread
          getSeconds >>= \started -> recordTime timers "task.spawnWait" (started - queued)
          remoteRunAndUpdateNodeStatus alloc

      -- Add all the tasks to NodeStatus
      liftIO $ Shared.withWrite_ nodeStatusVar $
        \s -> foldr NodeStatus.addTask s allocList
      queued <- getSeconds
      timed timers "nodeLoop.spawnTasks" $ mapM_ (spawnTask queued) allocList

    -- Run a RemoteTask and update NodeStatus when the task is
    -- finished.
    remoteRunAndUpdateNodeStatus :: (EstimatedTask a, NumCPUs) -> Job ()
    remoteRunAndUpdateNodeStatus t@(task, numCpus) = withGauge instruments.inFlight $ do
     dispatched <- getSeconds
     withWorkersFromPool workerPool node.address numCpus $ \workers -> do
      getSeconds >>= \acquired -> recordTime timers "task.acquireWorkers" (acquired - dispatched)
      -- TODO:
      -- Resolve input/output file paths from taskInfo, using pathResolveMapVar. Put output files to Data.Bimap?
      let localVirtualPaths = Set.filter (isNodeLocal config) $ taskInputPaths task
      pathResolveMap <- liftIO $ Shared.withRead pathResolveMapVar $ flip Map.restrictKeys localVirtualPaths
      let
        resolvePath :: VirtualFilePath -> ClusterFilePath
        resolvePath vp@(VirtualFilePath p) = fromMaybe defaultPath maybeResolvedPath where
          maybeResolvedPath = pathResolveMap !? vp
          -- pathResolveMap should contain all files created in the current Scheduler run.
          -- If some input files (e.g. TTTT blocks) have been computed earlier, they are not in the map.
          -- In that case, we just use the provided path and check that it is a global path.
          -- bootstrap-compute #1808: or a node-local file an earlier run left in the mirror, which the task map found there.
          defaultPath :: ClusterFilePath
            | isNodeLocal config vp = case config.localMirror of
                Just _  -> MirroredFilePath p
                Nothing -> error $ "Node-local input file not found in FilePathResolveMap! " ++ show vp
            | otherwise      = GlobalFilePath p

        localInputPaths = Set.map resolvePath localVirtualPaths

        checkFetchResponse :: Response -> Process ()
        checkFetchResponse r = case r of
          (FetchSuccess _)   -> return ()
          (FetchError paths) -> Log.throwError $ "Failed to fetch files: " ++ show paths
          _                  -> Log.throwError $ "Illegal Fetch response: " ++ show r

      -- NB: Our current logic implies that underying FilePath does not change when we resolve VirtualFilePath.
      --     Changing paths for the task is not trivial, since we do not supply input/output paths as task arguments.
      --     If we want to change the paths used in the actual computation, we have to change e.g. boundFiles.jsonDir etc.
      --     inputPaths and outputPaths from TaskInfo are not related directly to the actual computation performed by a task
      -- TODO: what about redirecting logs?
      -- NB: We need to fetch only node-local files from other nodes.
      --     We filter files in fileManager.fetchFilesToNode (before sending actual request to NodeLocalFileManager process),
      --     so we don't have to do it here.

      -- TODO: each ReusableWorker writes to its own log file,
      -- but it is currently used only in NodeLocalFileManager and does not print anything.
      -- Shall we redirect all logs to a single file?
      _ <- when (not $ Set.null localInputPaths) $ do
        reusableWorkers <- mapM toReusableWorker workers
        fetchResponse <- timed timers "task.fetchInputs" $ lift $
          fetchFilesToNode fileService localInputPaths node.address reusableWorkers
        lift $ checkFetchResponse fetchResponse

      -- If numCpus == 0, the task is not in fact running remotely (see CleanupTask and BoundTask).
      -- firstWorker = Nothing in that case.
      -- The names CanRunRemote and remoteRunTask are misleading in this case.
      -- TODO change API to make it clear and explicit?
      let firstWorker = listToMaybe workers

      -- TODO for debug
      selfPid <- lift getSelfPid
      timed timers "task.logStart" $ Log.info "remoteRunTask (masterPid,workerId,tag,numCPUs,priority,outputPaths)"
        (selfPid, workerCpuIdToString <$> (.workerId) <$> firstWorker, taskTag task, numCpus, taskQueue.elemPriority task, taskOutputPaths task)

      start <- liftIO getCurrentTime
      res <- withGauge instruments.running $ timed timers "task.remoteRun" $
        remoteRunTask firstWorker numCpus task
      end <- liftIO getCurrentTime
      let
        outputPathsMap = Map.fromSet (toClusterFilePath config node.address) $ taskOutputPaths task
        onDuplicate key _ _ = error $ "Output file path is used by more than one task: " ++ show key
      -- Add to Sheduler's FilePathResolveMap the files created by this task. This should happen before adding the task to finishedTaskQueue.
      liftIO $ Shared.withWrite_ pathResolveMapVar $ Map.unionWithKey onDuplicate outputPathsMap
      liftIO $ Shared.withWrite_ nodeStatusVar $ NodeStatus.removeTask t
      getSeconds >>= \freed -> recordTime timers "task.slot" (freed - dispatched)

      -- Map.union is left-biased and thus will override old file sizes (or estimates)
      liftIO $ Shared.withWrite_ fileSizeMapVar $ Map.union res.remoteTaskFileSizes
      registerRes <- timed timers "task.registerOutputs" $ lift $
        registerFilesOnNode fileService res.remoteTaskFileSizes node.address
      case registerRes of
        RegisterSuccess -> pure ()
        _               -> Log.throwError $ "Failed to register output files: " ++ show (node.address, registerRes)

      -- (bootstrap-compute #1707) The reply is checked: '<$>' with the result discarded never ran the check, so a failed
      -- decrement (an unknown file, or a count going negative) left the inputs' counts as they were, silently, and kept
      -- those files from ever being deleted. As for the dispatch's reserve-and-use request, a failure is an error.
      lift $ checkChangeActiveUsagesResponse =<< timed timers "task.decrementUsages"
        (decrementActiveFileUsages fileService (taskInputPaths task) node.address)

      -- The summaries from the sizes the input files had when the task ran:
      -- by now every input exists and its size has been measured.
      inputSizes <- liftIO $ Shared.withRead fileSizeMapVar $
        flip Map.restrictKeys (taskInputPaths task)
      let measured = estimationWithInputSizes inputSizes task
      (inputSummary, producerSummary) <- liftIO $ evaluate $
        force (measured.inputSummary, measured.producerSummary)

      -- TODO: use a node-specific TChangeNotifier here?
      notifyChangeM taskQueueNotifier
      liftIO $ writeQueue taskRecordQueue MkTaskRecord
        { task        = task
        , taskStart   = start
        , taskRuntime = diffUTCTime end start
        , taskMemory  = res.remoteTaskMemory
        , taskNode    = node
        , taskNumCPUs = numCpus
        , taskFileSizes =
            outputFileSizes (taskOutputs task) res.remoteTaskFileSizes
        -- What the task was scheduled on, recorded next to what it used, so
        -- that estimates can be checked against reality after the run.
        , taskEstimates = taskEstimatesAt numCpus (taskEstimation task)
        , taskStatKey = taskStatKey task
        , taskInputSummary = inputSummary
        , taskProducerSummary = producerSummary
        }
      getSeconds >>= \done -> recordTime timers "task.total" (done - dispatched)
      incrGauge instruments.finished
      -- NB: this should be the last operation, since the nodeLoop process is killed
      -- after monitorProgressAndDeps reads the last task from finishedTaskQueue!
      liftIO $ writeQueue finishedTaskQueue task

    getAndRunTasks :: Job ()
    getAndRunTasks = do
      newTasks <- getNewTasks
      status <- liftIO $ readShared nodeStatusVar
      let
        freeCpus = node.cpus - status.cpusInUse
        allocation = allocateCpusToTasks InProgressRun freeCpus (NonEmpty.toList newTasks)
      runRemoteTasks allocation

cleanupLoop
  :: Config -> Instruments -> FileService -> Shared IO (Map VirtualFilePath (Set WorkerAddr)) -> TChangeNotifier -> CleanupQueue
  -> Job ()
cleanupLoop config instruments fileService holdersVar taskQueueNotifier cleanupQueue =
  lift $ labelMyThread "scheduler: cleanupLoop" >> go
  where
  go = do
    mPaths <- readAndFlushQueue cleanupQueue
    let
      paths = [p | Just p <- NonEmpty.toList mPaths]
      shouldExit = any isNothing mPaths
      (localPaths, globalPaths) = partition (isNodeLocal config) paths
      -- TODO merge and/or check responses
      checkResponse response = case response of
        FileDeleted -> pure ()
        FileDoesNotExist -> pure ()
        _ -> do Log.err $ "Unexpected response: " <> show (response, localPaths)

    holders <- liftIO $ Shared.withRead holdersVar $ flip Map.restrictKeys (Set.fromList localPaths)
    localResponses <- timed instruments.timers "cleanup.deleteLocalFiles" $
      deleteFilesFromHolders fileService holders localPaths
    liftIO $ Shared.withWrite_ holdersVar $ flip Map.withoutKeys (Set.fromList localPaths)
    mapM_ checkResponse localResponses

    globalResponses <- deleteGlobalFiles fileService globalPaths
    mapM_ checkResponse globalResponses

    -- Notify task queue readers that we cleaned up some disk space.
    -- This helps if they couldn't reserve disk space for a task.
    notifyChangeM taskQueueNotifier
    unless shouldExit go


-- | Continually read tasks from 'finishedTaskQueue' and update the
-- ProgressMap and TaskGraph, returning when all tasks are
-- completed. Report progress whenever an update comes in, provided it
-- has been at least 'reportInterval' since the last progress
-- report. For each task, when all the dependencies of a task have
-- finished, enqueue the task in the 'taskQueue'.
monitorProgressAndDeps
  :: IsTask a
  => Config
  -> Instruments
  -> TPrioQueue TaskPriority (EstimatedTask a)
  -> TChangeNotifier
  -> Lock
  -> ConcurrentQueue (EstimatedTask a)
  -> TaskGraph (EstimatedTask a)
  -> CleanupDependenciesMap
  -> CleanupQueue
  -> (EstimatedTask a -> Process (EstimatedTask a))
  -- ^ Applied to each task when it becomes ready, before it is enqueued ('readyMemory').
  -> Map Node (Shared IO NodeStatus, TVar (IsNodeStalling (EstimatedTask a)))
  -> ProgressMap
  -> Job ()
monitorProgressAndDeps config instruments taskQueue taskQueueNotifier taskQueueLock finishedTaskQueue taskGraph initCleanupDepCounts cleanupQueue onReady nodeStatusMap initProgressMap = do
  labelMyThread "scheduler: monitorProgressAndDeps"
  Log.info "Building" (catMaybes (Map.keys initProgressMap))
  report initProgressMap
  start <- liftIO getCurrentTime

  monitorStallingHandle <- lift $ Async.asyncLinked $ Async.task $ do
    stalled <- waitForGlobalStalling
    _ <- Log.throwError $
      "All nodes are stalling: no tasks are running and the next task cannot be taken from the queue. "
      <> describeStalledTask config (Map.keys nodeStatusMap) stalled
    return ()
  lift $ throwOnAsyncFailed monitorStallingHandle

  let initDepCounts = TaskGraph.dependencyCounts taskGraph
  -- TODO initialize initCleanupDepCounts here instead of passing it
  startSeconds <- getSeconds
  go start startSeconds initDepCounts initCleanupDepCounts initProgressMap

  _ <- lift $ Async.cancelWait monitorStallingHandle

  finish <- liftIO getCurrentTime
  Log.info "Finished" ( catMaybes (Map.keys initProgressMap)
                      , diffUTCTime finish start
                      )
  where
    -- TODO: Order the tags appropriately
    -- TODO: Properly indent the progress bars
    report progressMap = do
      ProgressMap.displayLog progressMap
      nodeStatuses <- liftIO $ traverse (readShared . fst) nodeStatusMap
      Log.text $ "Nodes: \n" <> NodeStatus.display (Map.elems nodeStatuses)

    reportIfAfterInterval lastReportTime progressMap = do
      now <- liftIO getCurrentTime
      if now > addUTCTime config.reportInterval lastReportTime
        then timed timers "monitor.report" (report progressMap) >> pure now
        else pure lastReportTime

    timers = instruments.timers

    -- 'lastReceived': when the previous finished task was read, so that the
    -- time until the next read (forcing this iteration's lazy updates
    -- included) is recorded as processing.
    go lastReportTime lastReceived depCounts cleanupDepCounts progressMap
      | ProgressMap.isFinished progressMap = do
        writeQueue cleanupQueue Nothing
        pure ()
      | otherwise = do
          waiting <- getSeconds
          recordTime timers "monitor.processFinishedTask" (waiting - lastReceived)
          finishedTask <- liftIO (readQueue finishedTaskQueue)
          received <- getSeconds
          recordTime timers "monitor.waitFinishedTask" (received - waiting)
          incrGauge instruments.monitored
          let
            progressMap' = ProgressMap.update finishedTask progressMap
            (depCounts', newTasks) = TaskGraph.decrementReverseDependencies taskGraph depCounts finishedTask
            (cleanupDepCounts', pathsToCleanup) = runWriter $
              decrementCleanupCounts (taskFilesToCleanup config finishedTask) cleanupDepCounts
          ready <- progressMap' `seq` depCounts' `seq` cleanupDepCounts' `seq` lift (mapM onReady newTasks)
          requested <- getSeconds
          withLock taskQueueLock $ do
            acquired <- getSeconds
            recordTime timers "monitor.lockWait" (acquired - requested)
            mapM_ (TPrioQueue.write taskQueue) ready
            getSeconds >>= \released -> recordTime timers "monitor.lockHold" (released - acquired)
          writeListQueue cleanupQueue $ map Just pathsToCleanup
          notifyChangeM taskQueueNotifier
          lastReportTime' <- reportIfAfterInterval lastReportTime progressMap'
          go lastReportTime' received depCounts' cleanupDepCounts' progressMap'

    -- Wait until all nodes are stalling, and return the task they stall at.
    waitForGlobalStalling = do
      let isStallingVars = map snd $ Map.elems nodeStatusMap
      liftIO $ atomically $ (globalStallingAt <$> mapM readTVar isStallingVars) >>= maybe retry pure

-- | lab (#1066): dequeue attempts in 'dequeueClaim', counted under 'taskQueueLock', so that a node whose reservation failed can
-- tell whether another node looked at the queue while its task was out of it.
{-# NOINLINE labClaimLooks #-}
labClaimLooks :: IORef Int
labClaimLooks = unsafePerformIO $ newIORef 0

-- | lab (#1066): nodes whose last reservation failed; they dispatch under 'taskQueueLock' until one succeeds.
{-# NOINLINE labTightNodes #-}
labTightNodes :: IORef (Set WorkerAddr)
labTightNodes = unsafePerformIO $ newIORef Set.empty

-- | lab (#1066): whether a notification for given-back tasks is pending (at most one at a time).
{-# NOINLINE labReturnNotifyPending #-}
labReturnNotifyPending :: IORef Bool
labReturnNotifyPending = unsafePerformIO $ newIORef False

-- | lab (#1066): the delay of the notification after a task is given back to the queue, 1 s.
labReturnNotifyMicros :: Int
labReturnNotifyMicros = 1000 * 1000


type TaskRecords a = [TaskRecord a]

-- | The result of 'runTasksUntil'.
data RunResult a
  = Finished (TaskRecords a)
  -- | The deadline passed before all tasks finished. The tasks still
  -- running were killed. The records are of the tasks that finished.
  | StoppedAtDeadline (TaskRecords a)
  deriving (Functor)

runResultRecords :: RunResult a -> TaskRecords a
runResultRecords (Finished records)          = records
runResultRecords (StoppedAtDeadline records) = records

-- | Whether any of the tasks wrote an output that saves work for a later run: one that is not node-local, or any output with
-- the config's 'localMirror' (bootstrap-compute #1808), where each node copies its tasks' node-local outputs. Without a mirror,
-- 'Hyperion.Scheduler.TaskFiles.runTaskFiles' treats node-local paths as absent.
wroteGlobalOutput :: IsTask a => Config -> TaskRecords a -> Bool
wroteGlobalOutput config =
  any (any saved . taskOutputPaths . (.task))
  where
    saved p = isJust config.localMirror || not (isNodeLocal config p)

-- | Run the given tasks on the given list of nodes by initially
-- distributing largest memory tasks to nodes until we can't fit any
-- more. As tasks finish on a node, we start new tasks on that node,
-- given the newly available memory and cpus.
--
-- TODO: Check that no tasks require more memory than an entire node.
runTasks
  :: IsTask a
  => Config
  -> EstimatedTaskMap a
  -> Job (TaskRecords a)
runTasks config taskMap = fst <$> runTasksWithStats config taskMap

-- | 'runTasks', also returning where the scheduler spent its time. The
-- timers are logged at the end as well.
runTasksWithStats
  :: IsTask a
  => Config
  -> EstimatedTaskMap a
  -> Job (TaskRecords a, SchedulerStats)
runTasksWithStats config taskMap = do
  (result, stats) <- runTaskMap config Nothing (estimatedTasks taskMap)
  pure (runResultRecords (fmap originalTask result), stats)

-- | 'runTasks', stopping at the given time.
runTasksUntil
  :: IsTask a
  => Config
  -> UTCTime
  -> EstimatedTaskMap a
  -> Job (RunResult a)
runTasksUntil config deadline taskMap = do
  now <- liftIO getCurrentTime
  if now >= deadline
    then pure (StoppedAtDeadline [])
    else fmap originalTask . fst <$> runTaskMap config (Just deadline) (estimatedTasks taskMap)

-- | Run the action until the given time (see 'runUntil'). Returns whether it
-- finished.
finishesBefore :: Maybe UTCTime -> Job () -> Job Bool
finishesBefore Nothing action         = True <$ action
finishesBefore (Just deadline) action = isJust <$> runUntil deadline action

runTaskMap
  :: IsTask a
  => Config
  -> Maybe UTCTime
  -> TaskMap (EstimatedTask a)
  -> Job (RunResult (EstimatedTask a), SchedulerStats)
runTaskMap config deadline taskMap = do
  let
    taskGraph = TaskGraph.fromEdges taskMap
    cleanupDependencies = buildCleanupDependenciesMap config taskMap
  either Log.throw pure $ validateNodeLocalInputs config taskMap
  nodes <- getJobNodes config
  let independent = TaskGraph.independentKeys taskGraph
  case tasksExceedingNodeCpus nodes (`Set.member` independent) (Map.keys taskMap) of
    []     -> pure ()
    tooBig -> Log.throwError $ describeTasksExceedingNodeCpus nodes tooBig
  reportBeforeRun config nodes taskMap
  connectSeconds <- liftIO getWorkerConnectSeconds
  withWorkerConnectLimit connectSeconds $
    withFileService config nodes $ \fileService ->
    withWorkerPool nodes $ \workerPool ->
    withServiceWatch (fileServiceProcesses fileService <> workerPoolProcesses workerPool) $ do
      let
        getTaskPriority = taskPriority $ mkTaskPriorityHelper nodes taskGraph
        -- TODO: check disk space when computing initialAllocs
        -- TODO: seems that it is non-deterministic and often returns empty allocations, how???
        (initialAllocs, moreIndependentTasks) =
          --distributeTasksToNodes nodes (TaskGraph.independentKeys taskGraph)
          distributeTasksToNodesWithScores 0.75 config nodes (TaskGraph.independentKeys taskGraph) getTaskPriority

        toFileInfos t = Set.toList $ Set.union (taskInputs t) (taskOutputs t)
        toFileSizeMap t = Map.fromList
          [ (fileInfo.path, schedulingEstimate fileInfo.fileSize)
          | fileInfo <- toFileInfos t
          ]
        fileSizeEstimates = Map.unions $ map toFileSizeMap $ Set.toList $ TaskGraph.keys taskGraph

      -- TODO for debug
      Log.info "initialAllocs (node, numTasks)" $ Map.map Map.size initialAllocs
      -- NB: don't forget to call `notifyChangeM taskQueueNotifier` on any event
      --   that should trigger retrying in `blockUntilNewTask`!
      -- Currently, it's called when:
      -- 1. We add tasks to the queue (`TPrioQueue.write` in `monitorProgressAndDeps`)
      -- 2. We take a task from the queue (`TPrioQueue.read` in `dequeueTask`)
      -- 3. We finish task in `remoteRunAndUpdateNodeStatus`
      --   (i.e. available memory, CPUs and disk space are updated)
      -- TODO: the third case could be handled via separate notifiers for each node.
      taskQueueNotifier <- liftIO newChangeNotifierIO
      taskQueue <- TPrioQueue.new getTaskPriority
      -- A lock to ensure that `dequeueTask` is atomic.
      taskQueueLock <- liftIO mkExclusiveLock
      -- Will be updated with actual file sizes as they are created.
      fileSizeMapVar <- liftIO $ newShared fileSizeEstimates
      holdersVar <- liftIO $ newShared Map.empty
      pathResolveMapVar <- liftIO $ newShared Map.empty
      finishedTaskQueue <- newQueue
      taskRecordQueue <- newQueue
      cleanupQueue <- newQueue
      -- NB: here we don't need taskQueueNotifier and taskQueueLock,
      -- since no one is accessing taskQueue yet.
      mapM_ (TPrioQueue.write taskQueue) moreIndependentTasks
      instruments <- newInstruments
      startSeconds <- getSeconds
      nodeLoopMap
        :: Map Node
             ( (Shared IO NodeStatus, TVar (IsNodeStalling (EstimatedTask a)))
             , Async () )
        <- flip Map.traverseWithKey initialAllocs $
        \node alloc -> do
          nodeStatusVar <- liftIO $ newShared NodeStatus.empty
          isNodeStallingVar <- liftIO $ newTVarIO NotStalling
          -- TODO: move workerPool to nodeStatusVar?
          loopHandle <- asyncLinkedLocalJob $ do
            -- NB: If we don't catch an exception here, then
            -- `withReusableWorkerPool.release` will be called before rethrowing (and logging) it.
            -- `release` will kill other workers, causing other exceptions (DiedDisconnect).
            -- Thus the original exception will be lost.
            -- To prevent that, we catch, log and rethrow it.
            -- NB: `cancelWait` send `kill`signal to `runNodeLoop`,
            -- thus catching @SomeException will lead to logging unnecessary error message:
            --   ERROR: killed-by=pid://exp-9-55.expanse.sdsc.edu:41403:0:26,reason=cancel
            -- Thus we choose catch only certain popular exception types.
            -- (Exception type for `kill` is not exposed, so we cannot ignore `kill` and catch everything else.)
            -- For example, AsyncFailedException is thrown when a remote task throws exception.
            -- TODO: what other exceptions should we catch?
            -- TODO: implement graceful exit for runNodeLoop.
            runNodeLoop
              config
              instruments
              node
              fileService
              workerPool
              nodeStatusVar
              isNodeStallingVar
              taskQueue
              taskQueueNotifier
              taskQueueLock
              fileSizeMapVar
              pathResolveMapVar
              holdersVar
              finishedTaskQueue
              taskRecordQueue
              alloc
              `catches`
                [ Handler (Log.throw @_ @IOError)
                , Handler (Log.throw  @_ @AsyncFailedException)
                , Handler (Log.throw  @_ @RemoteError)
                ]
          lift $ throwOnAsyncFailed loopHandle
          pure ((nodeStatusVar, isNodeStallingVar), loopHandle)
      let
        nodeLoopHandleMap = fmap snd nodeLoopMap
        nodeStatusMap  = fmap fst nodeLoopMap

      cleanupLoopHandle <- asyncLinkedLocalJob $ cleanupLoop config instruments fileService holdersVar taskQueueNotifier cleanupQueue
      lift $ throwOnAsyncFailed cleanupLoopHandle

      samplesVar <- liftIO $ newIORef []
      mStatsFiles <- liftIO statsFiles
      masterNode <- lift $ asks processNode
      let
        takeSample = do
          now <- getSeconds
          queueLength <- atomically $ TPrioQueue.size taskQueue
          statuses <- traverse (readShared . fst) nodeStatusMap
          inFlight <- readGauge instruments.inFlight
          running <- readGauge instruments.running
          finished <- readGauge instruments.finished
          monitored <- readGauge instruments.monitored
          runtime <- takeRuntimeSample
          nodeSample <- takeNodeSample masterNode
          modifyIORef' samplesVar (MkSample
            { seconds     = now - startSeconds
            , queueLength = queueLength
            , cpusInUse   = sum [st.cpusInUse | st <- Map.elems statuses]
            , inFlight    = inFlight
            , running     = running
            , finished    = finished
            , monitored   = monitored
            , runtime     = runtime
            , node        = nodeSample
            } :)
        sampler = do
          labelMyThread "scheduler: sampler"
          let loop (n :: Int) = do
                takeSample
                when (n `mod` 60 == 59) $ forM_ mStatsFiles $ \files ->
                  writeSnapshot files startSeconds instruments samplesVar
                threadDelay 1000000
                loop (n + 1)
          loop 0

      let
        -- A failed run ends the node loops, and with them their tasks, before
        -- anything stops. Stopping a supervisor would fail its tasks, whose
        -- failures would interrupt the stopping of the other nodes.
        cancelNodeLoops = lift $ do
          mapM_ Async.cancel nodeLoopHandleMap
          awaitProcessesEnd $ map Async.asyncWorker $ Map.elems nodeLoopHandleMap

      finished <- bracket (liftIO (forkIO sampler)) (liftIO . killThread) $ \_ ->
       flip onException cancelNodeLoops $ finishesBefore deadline $ monitorProgressAndDeps
        config
        instruments
        taskQueue
        taskQueueNotifier
        taskQueueLock
        finishedTaskQueue
        taskGraph
        cleanupDependencies
        cleanupQueue
        (readyMemory instruments fileSizeMapVar)
        nodeStatusMap
        (ProgressMap.fromTasksTodo (TaskGraph.keys taskGraph))
      -- NB: we use cancelWait instead of e.g. cancelKill to ensure that nodeLoop task will finish with AsyncCancelled.
      -- Finishing with AsyncFailed or AsyncLinkFailed will trigger throwOnAsyncFailed.
      -- At the deadline, this also kills the running tasks: they are linked to their nodeLoop.
      mapM_ (lift . Async.cancelWait) nodeLoopHandleMap
      -- The cleanup loop exits only after all tasks finish.
      void $ lift $ (if finished then Async.wait else Async.cancelWait) cleanupLoopHandle
      liftIO takeSample
      endSeconds <- getSeconds
      records <- flushQueue taskRecordQueue
      reportAfterRun records
      timers <- readTimers instruments.timers
      samples <- liftIO $ reverse <$> readIORef samplesVar
      let stats = MkSchedulerStats
            { wallSeconds = endSeconds - startSeconds
            , timers      = timers
            , samples     = samples
            }
      logTimers stats
      forM_ mStatsFiles $ \files -> liftIO $ writeSnapshot files startSeconds instruments samplesVar
      -- The deadline can come after the last task finished.
      result <- if finished || length records == Map.size taskMap
        then pure (Finished records)
        else StoppedAtDeadline records <$ Log.text "Stopped at the deadline"
      pure (result, stats)

logTimers :: SchedulerStats -> Job ()
logTimers stats = Log.info "Scheduler timers (name, count, total s, max s)"
  ( roundMs stats.wallSeconds
  , [ (name, t.count, roundMs t.totalSeconds, roundMs t.maxSeconds)
    | (name, t) <- Map.toList stats.timers ]
  )
  where
    roundMs :: Double -> Double
    roundMs x = fromIntegral (round (x * 1000) :: Integer) / 1000

-- | Where the periodic snapshot of a run's timers goes: the folder
-- HYPERION_SCHEDULER_STATS_DIR names, or else the folder beside the run's log
-- file that its workers log to ('Hyperion.Scheduler.WorkerPool.newWorkerPool').
-- Nothing only when the log goes to stderr and the variable is unset.
-- A generation that is stopped from outside (at its first SDPB call, or at
-- its allocation's end) never reaches 'logTimers', and no production run set
-- the variable, so until bootstrap-compute #1807 the timers that split a task's
-- slot time were never recorded at size.
statsFiles :: IO (Maybe OsPath)
statsFiles = do
  mDir <- lookupEnv "HYPERION_SCHEDULER_STATS_DIR"
  mLog <- Log.getLogFile
  forM ((fromString <$> mDir) <|> (dropExtension <$> mLog)) $ \dir -> do
    createDirectoryIfMissing True dir
    t <- getMonotonicTimeNSec
    pure $ dir </> fromString ("scheduler_stats_" <> show t <> ".json")

writeSnapshot :: OsPath -> Double -> Instruments -> IORef [Sample] -> IO ()
writeSnapshot file startSeconds instruments samplesVar = do
  now <- getSeconds
  timers <- readTimers instruments.timers
  samples <- reverse <$> readIORef samplesVar
  encodeJsonFileAtomic file MkSchedulerStats
    { wallSeconds = now - startSeconds
    , timers      = timers
    , samples     = samples
    }

-- | (bootstrap-compute #1066, #1497, #1616) When a task becomes ready, its memory estimate is computed again by its own model
-- at its inputs' measured sizes, which are all known by then: 'fileSizeMapVar' takes each output's size before its task is
-- reported finished. The task map is estimated once, before anything runs, at the inputs' estimated sizes, which descend
-- through the graph from estimated outputs: at O(2) nmax 14 (#1606's Lm, 56217133) an SDPB.Part with 23 MB of chunks was
-- planned at 4.7 GB of them and reserved 108 GB (it used 0.55 GB). Parts at the head of the queue, reserved ~25 GB each where
-- they used ~5.5 GB, filled every node's memory with eight of them and held every smaller ready task behind them for two
-- windows of ~3 minutes (#1616). Only an estimate that is the task's own model ('EstimatedByTask') is replaced; one from
-- statistics stays. File sizes and the runtime estimate stay as they were. This was the behaviour from #1497 until
-- 1ccee59 dropped it, because Part's model then underestimated parts at their real inputs; its model since
-- hyperion-bootstrap c80c532 (#1592) covers them. Each re-estimate is counted as "monitor.readyMemory.<tag>".
readyMemory
  :: IsTask a => Instruments -> Shared IO FileSizeMap -> EstimatedTask a -> Process (EstimatedTask a)
readyMemory instruments fileSizeMapVar t = case (taskResourceEstimates t).memory of
  EstimatedByTask _ -> do
    sizes <- liftIO $ Shared.withRead fileSizeMapVar $ flip Map.restrictKeys (taskInputPaths t)
    let now = (estimationWithInputSizes sizes t).estimates.memory
    _ <- liftIO $ evaluate (schedulingEstimate now)
    countEvent instruments.timers ("monitor.readyMemory." <> fromMaybe "untagged" (taskTag t))
    pure (withMemoryEstimate now t)
  _ -> pure t

-- Files that can be removed (if there are no other dependencies)
-- when the task finished
-- NB: if an output file is never used by any other task, we should delete it too.
-- That's why we take both input and output paths.
-- TODO: remove also all global files with FileTreatment = RemoveFile?
-- TODO: make isNodeLocal configurable?
taskFilesToCleanup
  :: (IsTask a)
  => Config
  -> a
  -> Set VirtualFilePath
taskFilesToCleanup config task = Set.filter (isNodeLocal config) $ taskInputPaths task <> taskOutputPaths task

-- File path -> Number of tasks having this file as input or output
-- When this number goes to zero, we can delete this file
type CleanupDependenciesMap = Map VirtualFilePath Int

-- | The task's estimation with its input files at the given sizes. It reuses
-- the task's shape: only the input summaries and the models are computed
-- again.
estimationWithInputSizes
  :: IsTask a
  => Map VirtualFilePath FileSize -> EstimatedTask a -> TaskEstimation
estimationWithInputSizes sizes task = (taskShape task).estimate known
  where
    infos = Map.fromList [ (i.path, i) | i <- Set.toList (taskInputs task) ]
    -- 'fileSizeMapVar' starts with every task's files, so every input has a
    -- size.
    known file =
      case (Map.lookup file.path infos, Map.lookup file.path sizes) of
        (Just info, Just size) -> info { fileSize = EstimatedByTask size }
        _ -> error $
          "estimationWithInputSizes: no size for input " <> show file.path

-- Nothing means "no more cleanups expected, exit"
type CleanupQueue = ConcurrentQueue (Maybe VirtualFilePath)

buildCleanupDependenciesMap
  :: IsTask a
  => Config
  -> TaskMap a
  -> CleanupDependenciesMap
buildCleanupDependenciesMap config taskMap = cleanupMap where
  tasks = Map.keys taskMap
  partialCleanupMap task = Map.fromSet (const 1) $ taskFilesToCleanup config task
  cleanupMap = Map.unionsWith (+) $ map partialCleanupMap tasks

decrementCleanupCount
  :: VirtualFilePath
  -> CleanupDependenciesMap
  -> Writer [VirtualFilePath] CleanupDependenciesMap
decrementCleanupCount path depMap = Map.alterF go path depMap where
  go (Just i)
    | i > 1     = pure (Just (i-1))
    | otherwise = tell [path] >> pure Nothing
  go Nothing = error "decrementCleanupCount: path not present in map"

decrementCleanupCounts
  :: Set VirtualFilePath
  -> CleanupDependenciesMap
  -> Writer [VirtualFilePath] CleanupDependenciesMap
decrementCleanupCounts paths depMap =
  foldM (\m p -> decrementCleanupCount p m) depMap (Set.toList paths)
