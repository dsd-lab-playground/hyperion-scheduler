{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase            #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE StaticPointers        #-}

module Hyperion.Scheduler.ReusableWorker where

import Control.DeepSeq                            (NFData)
import Control.Distributed.Process                (NodeId, Process, ProcessId,
                                                   SendPort, getSelfPid, link,
                                                   processNodeId, sendChan,
                                                   spawnLocal, unlink)
import Control.Distributed.Process.Extras.Time    (Delay (..))
import Control.Distributed.Process.ManagedProcess
import Control.Monad.Catch                        (bracket)
import Control.Monad.Trans                        (lift)
import Data.Binary
import Data.Typeable                              (Typeable)
import GHC.Generics                               (Generic)
import Hyperion                                   (Closure, Dict (..), Job,
                                                   Static (..), WorkerAddr, cAp,
                                                   cPure,
                                                   remoteEvalOnWorkerWithCustomLog)
import Hyperion.Log                               qualified as Log
import Hyperion.OsPath                            (OsPath)
import Hyperion.Scheduler.RemoteUtil              (RemoteService (..),
                                                   callOnNode,
                                                   startRemoteService,
                                                   stopRemoteService,
                                                   timeForServiceToStart)

data ReusableWorker = ReusableWorker ProcessId
  deriving (Generic, Binary, Eq, Show, Ord, NFData)

instance Static (Binary ReusableWorker) where
  closureDict = static Dict

getNodeId :: ReusableWorker -> NodeId
getNodeId (ReusableWorker pid) = processNodeId pid

workerMain :: Process ()
workerMain = serve () (statelessInit Infinity) statelessProcess


withLocalReusableWorker :: (ReusableWorker -> Process a) -> Process a
withLocalReusableWorker = bracket acquire release where
  acquire = do
    workerPid <- spawnLocal workerMain
    Log.debug "Spawned local ReusableWorker" workerPid
    return $ ReusableWorker workerPid
  release (ReusableWorker pid) = shutdown pid


-- | Start a service that is a 'ReusableWorker'.
spawnRemoteReusableWorker :: WorkerAddr -> OsPath -> Job RemoteService
spawnRemoteReusableWorker workerAddr logPath = do
  service <- startRemoteService timeForServiceToStart ("ReusableWorker on " <> show workerAddr)
    (remoteEvalOnWorkerWithCustomLog (const logPath) workerAddr)
    (\startupPort -> static startReusableWorker `cAp` cPure startupPort)
  lift $ link service.pid
  pure service

  where
  startReusableWorker :: SendPort ProcessId -> Process ()
  startReusableWorker sendPort = do
    Log.textAt Log.Debug "Start ReusableWorker"
    selfPid <- getSelfPid
    sendChan sendPort selfPid
    workerMain

deleteReusableWorker :: RemoteService -> Process ()
deleteReusableWorker service = do
  -- TODO for debug
  Log.debug "deleteReusableWorker" service.pid
  unlink service.pid
  stopRemoteService shutdown service

-- TODO actually use server to have more control of the tasks?
runOnReusableWorker
  :: (Typeable a, Static (Binary a))
  => ReusableWorker -> Closure (Process a) -> Process a
runOnReusableWorker w closure = do
  callOnNode (getNodeId w) closure
