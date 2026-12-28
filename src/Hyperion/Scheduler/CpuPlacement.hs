{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE StrictData          #-}

-- | Placement within a node. The master has already reserved the number
-- of CPUs. The supervisor chooses which ones, independently of worker slots.
module Hyperion.Scheduler.CpuPlacement
  ( CpuPool
  , discover
  , newPool
  , withCpus
  , checkReturned
  , bindWorker
  , allowedCpus
  ) where

import Control.Concurrent.STM (TVar, atomically, newTVarIO, readTVar,
                               readTVarIO, throwSTM, writeTVar)
import Control.Exception      (throwIO)
import Control.Monad          (unless, when)
import Control.Monad.Catch    (MonadMask, bracket)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.IntSet            (IntSet)
import Data.IntSet            qualified as IntSet
import Data.List              (intercalate, sort, sortOn, stripPrefix)
import Data.Ord               (Down (..))
import System.Directory       (findExecutable, listDirectory)
import System.IO              (readFile')
import System.IO.Error        (tryIOError)
import System.Posix.Process   (getProcessID)
import System.Process         (readProcess)
import Text.Read              (readMaybe)

-- | The immutable memory domains partition the CPUs available to this job.
data CpuPool = MkCpuPool
  { domains :: [IntSet]
  , free    :: TVar IntSet
  }

-- | Discover the job's actual CPU numbers once per supervisor. Missing
-- Linux interfaces or a smaller allocation than advertised disable binding.
discover :: Int -> IO (Either String CpuPool)
discover slots = do
  result <- tryIOError $ do
    tool <- findExecutable "taskset"
    when (tool == Nothing) $ ioError (userError "taskset unavailable")
    allowed <- allowedCpus
    let root = "/sys/devices/system/node/"
    names <- listDirectory root
    let nodes = sort [n | name <- names, Just suffix <- [stripPrefix "node" name],
                          Just n <- [readMaybe @Int suffix]]
    let readDomain n = readCpuList (root <> "node" <> show n <> "/cpulist")
    groups <- traverse readDomain nodes
    let domains = filter (not . IntSet.null) (map (IntSet.intersection allowed) groups)
    unless (IntSet.unions domains == allowed && IntSet.size allowed >= slots) $
      ioError (userError "memory domains do not cover the job's CPUs or too few CPUs allowed")
    newPool domains
  pure $ either (Left . show) Right result

-- | CPUs allowed to the calling thread, including any restriction by Slurm.
allowedCpus :: IO IntSet
allowedCpus = do
  status <- readFile' "/proc/thread-self/status"
  case [value | line <- lines status, Just value <- [stripPrefix "Cpus_allowed_list:" line]] of
    [value] -> parseCpuList value
    _       -> ioError (userError "missing Cpus_allowed_list")

readCpuList :: FilePath -> IO IntSet
readCpuList path = readFile' path >>= parseCpuList

-- Linux lists individual CPUs and inclusive ranges separated by commas.
parseCpuList :: String -> IO IntSet
parseCpuList input =
  case traverse range (words [if c == ',' then ' ' else c | c <- input]) of
    Just ranges -> pure (IntSet.fromList (concat ranges))
    Nothing     -> ioError (userError ("invalid CPU list " <> show input))
  where
    range token = case break (== '-') token of
      (a, []) -> (:[]) <$> readMaybe a
      (a, '-':b) -> do
        first <- readMaybe a
        lastCpu <- readMaybe b
        if first <= lastCpu then Just [first .. lastCpu] else Nothing
      _ -> Nothing

-- | Start with every CPU available. The domains must be disjoint.
newPool :: [IntSet] -> IO CpuPool
newPool domains = do
  let allCpus = IntSet.unions domains
  when (IntSet.null allCpus || IntSet.size allCpus /= sum (map IntSet.size domains)) $
    ioError (userError "empty CPU pool or overlapping memory domains")
  free <- newTVarIO allCpus
  pure MkCpuPool { domains = domains, free = free }

-- | Use the tightest fit, preserving larger groups. If none fits, fill
-- from the largest pieces first to cross as few boundaries as possible.
choose :: Int -> [IntSet] -> IntSet
choose width groups =
  case sortOn IntSet.size (filter ((>= width) . IntSet.size) groups) of
    group : _ -> prefix [group]
    []        -> prefix (sortOn (Down . IntSet.size) groups)
  where
    prefix = IntSet.fromList . take width . concatMap IntSet.toAscList

-- | Hold the actual CPUs until a request returns, fails or is cancelled.
-- A shortage is a disagreement with the master. Waiting would hide a leak.
withCpus :: (MonadMask m, MonadIO m) => CpuPool -> Int -> (IntSet -> m a) -> m a
withCpus pool width = bracket acquire release
  where
    acquire = liftIO $ atomically $ do
      free <- readTVar pool.free
      when (width <= 0 || width > IntSet.size free) $
        throwSTM (userError ("invalid CPU request " <> show width <> ", free " <> show free))
      let cpus = choose width (map (IntSet.intersection free) pool.domains)
      writeTVar pool.free $! IntSet.difference free cpus
      pure cpus
    release cpus = liftIO $ atomically $ do
      free <- readTVar pool.free
      unless (IntSet.disjoint free cpus) $
        throwSTM (userError ("CPUs already released " <> show cpus))
      writeTVar pool.free $! IntSet.union free cpus

-- | Once all slots have stopped the pool must contain exactly its initial set.
checkReturned :: CpuPool -> IO ()
checkReturned pool = do
  free <- readTVarIO pool.free
  let expected = IntSet.unions pool.domains
  unless (free == expected) $
    throwIO (userError ("expected all CPUs " <> show expected <> ", free " <> show free))

-- | A fresh worker already has several runtime threads. Bind all of them
-- before running its one task, so a child inherits the same mask whichever
-- thread launches it. The supervisor and other workers are unaffected.
bindWorker :: IntSet -> IO ()
bindWorker cpus = do
  allowed <- allowedCpus
  unless (cpus `IntSet.isSubsetOf` allowed) $
    ioError (userError ("assignment outside worker mask " <> show (cpus, allowed)))
  pid <- getProcessID
  let mask = intercalate "," (map show (IntSet.toAscList cpus))
  _ <- readProcess "taskset" ["-apc", mask, show pid] ""
  actual <- allowedCpus
  unless (actual == cpus) $
    ioError (userError ("requested CPUs " <> mask <> ", got " <> show actual))
