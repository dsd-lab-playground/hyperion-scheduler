{-# LANGUAGE BangPatterns          #-}
{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}

-- | Where a 'Hyperion.Scheduler.RunTasks.runTasks' spends its time: named
-- timers around the steps that could serialize scheduling, and a timeline of
-- queue length and resource use.
--
-- A timer's name says what it covers; see its call site in
-- "Hyperion.Scheduler.RunTasks". A timer with zero total time is a counter.
module Hyperion.Scheduler.RunTasks.SchedulerStats
  ( SchedulerStats (..)
  , TimerStats (..)
  , Sample (..)
  , RuntimeSample (..)
  , takeRuntimeSample
  , NodeSample (..)
  , takeNodeSample
  , Instruments (..)
  , newInstruments
  , Timers
  , newTimers
  , recordTime
  , countEvent
  , timed
  , readTimers
  , Gauge
  , newGauge
  , withGauge
  , incrGauge
  , readGauge
  , getSeconds
  ) where

import Control.Monad.Catch    (MonadMask, bracket_)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson             (ToJSON)
import Data.IORef             (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Map.Strict        (Map)
import Data.Map.Strict        qualified as Map
import Data.Text              (Text)
import GHC.Clock              (getMonotonicTime)
import Data.Word              (Word32, Word64)
import GHC.Generics           (Generic)
import GHC.Stats              (GCDetails (..), RTSStats (..), getRTSStats,
                               getRTSStatsEnabled)
import System.CPUTime         (getCPUTime)
import Control.Distributed.Process                (NodeStats (..), getLocalNodeStats)
import Control.Distributed.Process.Internal.Types (LocalNode, ValidLocalNodeState (..),
                                                   withValidLocalState)
import Control.Distributed.Process.Node           (runProcess)
import Control.Concurrent.MVar                    (newEmptyMVar, putMVar, takeMVar)

-- | What one 'runTasks' measured.
data SchedulerStats = MkSchedulerStats
  { wallSeconds :: Double
  , timers      :: Map Text TimerStats
  , samples     :: [Sample]
  } deriving (Show, Generic, ToJSON)

data TimerStats = MkTimerStats
  { count        :: !Int
  , totalSeconds :: !Double
  , maxSeconds   :: !Double
  } deriving (Show, Generic, ToJSON)

instance Semigroup TimerStats where
  a <> b = MkTimerStats
    { count        = a.count + b.count
    , totalSeconds = a.totalSeconds + b.totalSeconds
    , maxSeconds   = max a.maxSeconds b.maxSeconds
    }

-- | The scheduler's state at one moment.
data Sample = MkSample
  { seconds     :: !Double -- ^ since 'runTasks' started
  , queueLength :: !Int    -- ^ tasks ready to run, not yet dispatched
  , cpusInUse   :: !Int    -- ^ CPUs allocated to tasks, over all nodes
  , inFlight    :: !Int    -- ^ tasks between dispatch and completion
  , running     :: !Int    -- ^ tasks inside 'remoteRunTask'
  , finished    :: !Int
  , monitored   :: !Int    -- ^ finished tasks that the monitor has read
  , runtime     :: !RuntimeSample
  , node        :: !NodeSample
  } deriving (Show, Generic, ToJSON)

-- | The master's distributed-process node (bootstrap-compute #1807). Every process start
-- ('Control.Distributed.Process.spawnLocal') and every process death take the node's state lock, and a death scans
-- all of the node's outgoing connections while holding it; monitors, links and deaths all pass through the node's
-- one controller thread, whose acknowledgement 'Control.Distributed.Process.unmonitor' waits for.
data NodeSample = MkNodeSample
  { connections     :: !Int    -- ^ the node's outgoing connections, one per (sender, destination) pair
  , processes       :: !Int    -- ^ processes alive on the node
  , stateLockWait   :: !Double -- ^ seconds to take the node's state lock and count the two maps
  , controllerTrip  :: !Double -- ^ seconds for a new process to ask the node controller for its counts and get them
  , monitors        :: !Int    -- ^ monitors the controller holds
  , links           :: !Int    -- ^ links the controller holds
  } deriving (Show, Generic, ToJSON)

takeNodeSample :: MonadIO m => LocalNode -> m NodeSample
takeNodeSample localNode = liftIO $ do
  t0 <- getMonotonicTime
  (nConnections, nProcesses) <- withValidLocalState localNode $ \st ->
    let !c = Map.size st._localConnections
        !p = Map.size st._localProcesses
    in pure (c, p)
  t1 <- getMonotonicTime
  reply <- newEmptyMVar
  runProcess localNode $ getLocalNodeStats >>= liftIO . putMVar reply
  stats <- takeMVar reply
  t2 <- getMonotonicTime
  pure MkNodeSample
    { connections    = nConnections
    , processes      = nProcesses
    , stateLockWait  = t1 - t0
    , controllerTrip = t2 - t1
    , monitors       = stats.nodeStatsMonitors
    , links          = stats.nodeStatsLinks
    }

-- | This process's CPU, and what its RTS reports, if it runs with @+RTS -T@.
data RuntimeSample = MkRuntimeSample
  { cpuSeconds        :: !Double -- ^ all threads of the process
  , mutatorCpuSeconds :: !(Maybe Double)
  , gcCpuSeconds      :: !(Maybe Double)
  , gcWallSeconds     :: !(Maybe Double)
  , gcs               :: !(Maybe Word32)
  , majorGcs          :: !(Maybe Word32)
  , liveBytes         :: !(Maybe Word64)
  , memInUseBytes     :: !(Maybe Word64)
  , maxMemInUseBytes  :: !(Maybe Word64)
  } deriving (Show, Generic, ToJSON)

takeRuntimeSample :: MonadIO m => m RuntimeSample
takeRuntimeSample = liftIO $ do
  cpu <- getCPUTime
  enabled <- getRTSStatsEnabled
  mStats <- if enabled then Just <$> getRTSStats else pure Nothing
  let seconds ns = fromIntegral ns / 1e9 :: Double
  pure MkRuntimeSample
    { cpuSeconds        = fromIntegral cpu / 1e12
    , mutatorCpuSeconds = seconds . (.mutator_cpu_ns) <$> mStats
    , gcCpuSeconds      = seconds . (.gc_cpu_ns) <$> mStats
    , gcWallSeconds     = seconds . (.gc_elapsed_ns) <$> mStats
    , gcs               = (.gcs) <$> mStats
    , majorGcs          = (.major_gcs) <$> mStats
    , liveBytes         = (.gc.gcdetails_live_bytes) <$> mStats
    , memInUseBytes     = (.gc.gcdetails_mem_in_use_bytes) <$> mStats
    , maxMemInUseBytes  = (.max_mem_in_use_bytes) <$> mStats
    }

-- | What the scheduler's threads record into.
data Instruments = MkInstruments
  { timers   :: Timers
  , inFlight :: Gauge -- ^ see 'Sample'
  , running  :: Gauge
  , finished :: Gauge
  , monitored :: Gauge
  }

newInstruments :: MonadIO m => m Instruments
newInstruments = MkInstruments <$> newTimers <*> newGauge <*> newGauge <*> newGauge <*> newGauge

newtype Timers = MkTimers (IORef (Map Text TimerStats))

newTimers :: MonadIO m => m Timers
newTimers = liftIO $ MkTimers <$> newIORef Map.empty

recordTime :: MonadIO m => Timers -> Text -> Double -> m ()
recordTime (MkTimers ref) name t = liftIO $ atomicModifyIORef' ref $ \m ->
  (Map.insertWith (<>) name (MkTimerStats 1 t t) m, ())

countEvent :: MonadIO m => Timers -> Text -> m ()
countEvent timers name = recordTime timers name 0

-- | Time an action. Nothing is recorded if it throws.
timed :: MonadIO m => Timers -> Text -> m a -> m a
timed timers name go = do
  start <- getSeconds
  x <- go
  end <- getSeconds
  recordTime timers name (end - start)
  pure x

readTimers :: MonadIO m => Timers -> m (Map Text TimerStats)
readTimers (MkTimers ref) = liftIO $ readIORef ref

-- | A number of things currently in some state.
newtype Gauge = MkGauge (IORef Int)

newGauge :: MonadIO m => m Gauge
newGauge = liftIO $ MkGauge <$> newIORef 0

withGauge :: (MonadIO m, MonadMask m) => Gauge -> m a -> m a
withGauge g = bracket_ (addGauge g 1) (addGauge g (-1))

incrGauge :: MonadIO m => Gauge -> m ()
incrGauge g = addGauge g 1

addGauge :: MonadIO m => Gauge -> Int -> m ()
addGauge (MkGauge ref) d = liftIO $ atomicModifyIORef' ref $ \n -> (n + d, ())

readGauge :: MonadIO m => Gauge -> m Int
readGauge (MkGauge ref) = liftIO $ readIORef ref

-- | Monotonic time in seconds.
getSeconds :: MonadIO m => m Double
getSeconds = liftIO getMonotonicTime
