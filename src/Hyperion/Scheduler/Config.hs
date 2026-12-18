module Hyperion.Scheduler.Config where

import Data.Time.Clock          (NominalDiffTime)
import Hyperion.OsPath          (OsPath)
import Hyperion.Scheduler.Types (FileSize, MemorySize)

-- TODO split into several (nested?) configs
data Config = MkConfig
  { nodeMemory           :: MemorySize -- ^ Total memory on the node
  , nodeLocalStorageSize :: FileSize
  , localStoragePath     :: OsPath -- ^ The node-local paths are those under it; none if empty
  , reportInterval       :: NominalDiffTime
  , localMirror          :: Maybe OsPath
    -- ^ bootstrap-compute #1808: a folder on the shared filesystem that mirrors 'localStoragePath', so that a run cut by its
    -- allocation's end (a @preempt@ piece) leaves its finished node-local files for the next run. Each node copies the
    -- node-local outputs of the tasks it ran there in the background, off the tasks' CPUs, and deletes a copy when the run
    -- deletes the file; a new run finds such a file in the mirror ('Hyperion.Scheduler.TaskFiles.runTaskFiles') and copies it
    -- onto the node of a task that reads it. A node-local path @<localStoragePath>/r@ is mirrored at @<localMirror>/r@
    -- ('Hyperion.Scheduler.FilePath.mirrorPath'). Nothing: node-local files are lost with the job, as before.
  }
