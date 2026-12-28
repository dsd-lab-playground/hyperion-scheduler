{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE StaticPointers        #-}

module Hyperion.Scheduler.RunTasks.RemoteRunTask
  ( RemoteRunTaskResult(..)
  , emptyRemoteRunTaskResult
  , remoteRunTask
  )
where

import Control.Monad.IO.Class         (MonadIO, liftIO)
import Control.Monad.Reader           (local)
import Data.Binary                    (Binary)
import Data.Map.Strict                (Map)
import Data.Map.Strict                qualified as Map
import Data.Set                       (Set)
import Data.Set                       qualified as Set
import Data.Time.Clock                (NominalDiffTime)
import GHC.Generics                   (Generic)
import Hyperion                       (Dict (..), Job, Static (..), cAp, cPure,
                                       setTaskCpus)
import Hyperion.Log                   qualified as Log
import Hyperion.Scheduler.FilePath    (VirtualFilePath (VirtualFilePath))
import Hyperion.Scheduler.Task.IsTask (IsTask (..), taskOutputPaths)
import Hyperion.Scheduler.Types       (FileSize (..), MemorySize (..), NumCPUs)
import Hyperion.Scheduler.Util        (measureRealTime)
import Hyperion.Scheduler.WorkerPool  (TWorker, remoteRunOnNewWorker)
import Hyperion.Util                  (peakResidentSetSizeSelfOrChildren)
import System.Directory.OsPath        (getFileSize)

data RemoteRunTaskResult = MkRemoteRunTaskResult
  { remoteTaskMemory       :: Maybe MemorySize
  , remoteTaskTimeOnWorker :: Maybe NominalDiffTime
  , remoteTaskFileSizes    :: Map VirtualFilePath FileSize
  }
  deriving (Generic, Binary, Show)

instance Static (Binary Hyperion.Scheduler.RunTasks.RemoteRunTask.RemoteRunTaskResult) where
  closureDict = static Dict

-- | The result of a task that runs no computation.
emptyRemoteRunTaskResult :: RemoteRunTaskResult
emptyRemoteRunTaskResult = MkRemoteRunTaskResult
  { remoteTaskMemory       = Nothing
  , remoteTaskTimeOnWorker = Nothing
  , remoteTaskFileSizes    = Map.empty
  }

-- | Run the task on its worker, and return what it used and the sizes of its
-- output files.
runAndMeasure
  :: MonadIO m
  => Set VirtualFilePath
  -> m ()
  -> m RemoteRunTaskResult
runAndMeasure files go = do
  (time, ()) <- measureRealTime go
  peakKilobytes <- liftIO peakResidentSetSizeSelfOrChildren
  let
    getSize (VirtualFilePath p) = liftIO $ getFileSize p
    pathAndSize p = do
      size <- getSize p
      return (p, fromIntegral size)
  fileSizes <- Map.fromList <$> mapM pathAndSize (Set.toList files)
  return $ MkRemoteRunTaskResult
    { remoteTaskMemory       = Just $ MemorySize $ 1024 * fromIntegral peakKilobytes
    , remoteTaskTimeOnWorker = Just time
    , remoteTaskFileSizes    = fileSizes
    }

remoteRunTask :: IsTask a => Maybe TWorker -> NumCPUs -> a -> Job RemoteRunTaskResult
remoteRunTask mWorker numCpus task = case taskClosure task of
  Nothing -> pure emptyRemoteRunTaskResult
  Just getClosure -> case mWorker of
    -- 'Hyperion.Scheduler.Task.TaskMap.validateTaskMap' rejects a task that has
    -- work to run yet allows itself no CPUs, so this is reachable only for an
    -- 'IsTask' that bypassed validation.
    Nothing -> Log.throwError $
      "remoteRunTask has work to run but no worker to run it on, because the \
      \task was allocated no CPUs: " <> show (taskTag task, numCpus)
    Just w -> do
      -- The supervisor uses this width when assigning the worker its CPUs.
      local (setTaskCpus numCpus) $
        remoteRunOnNewWorker w $
        static runAndMeasure
        -- TODO: measure input file sizes too?
        `cAp` cPure (taskOutputPaths task)
        `cAp` getClosure numCpus
