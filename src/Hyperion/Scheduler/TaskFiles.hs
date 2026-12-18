{-# LANGUAGE DerivingStrategies    #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase            #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE StaticPointers        #-}
{-# LANGUAGE TupleSections         #-}
{-# LANGUAGE TypeApplications      #-}
{-# LANGUAGE UndecidableInstances  #-}

-- | Queries about task files on disk. A task's input and output files are
-- regular files, never directories.
module Hyperion.Scheduler.TaskFiles where

import Control.Concurrent.Async       (replicateConcurrently)
import Control.Concurrent.MVar        (modifyMVar, newMVar)
import Control.Exception              (IOException, throwIO, try)
import Control.Monad                  (unless)
import Control.Monad.Catch            (MonadCatch, MonadMask, MonadThrow)
import Control.Monad.IO.Class         (MonadIO, liftIO)
import Control.Monad.Reader           (ReaderT, ask, runReaderT)
import Control.Monad.Trans            (MonadTrans (..))
import Data.ByteString.Short          (useAsCString)
import Data.IORef                     (IORef, atomicModifyIORef', newIORef,
                                       readIORef)
import Data.Int                       (Int64)
import Data.Map.Strict                (Map)
import Data.Map.Strict                qualified as Map
import Data.Maybe                     (isJust)
import Data.Set                       qualified as Set
import Foreign.C.Error                (errnoToIOError, getErrno)
import Foreign.C.String               (CString)
import Foreign.C.Types                (CInt (..))
import Foreign.Marshal.Alloc          (alloca)
import Foreign.Ptr                    (Ptr)
import Foreign.Storable               (peek)
import GHC.Clock                      (getMonotonicTimeNSec)
import Hyperion                       (Dict (..), Static (..))
import Hyperion.OsPath                (OsPath, normalise, (</>))
import Hyperion.Scheduler.Config      (Config (..))
import Hyperion.Scheduler.FilePath    (isLocalPath, mirrorPath)
import Hyperion.Scheduler.Types       (FileSize)
import System.Directory.OsPath        (listDirectory)
import System.IO.Error                (isDoesNotExistError)
import System.OsString.Internal.Types (OsString (..), PosixString (..))

class Monad m => MonadTaskFiles m where
  -- | The size of the regular file at the path, 'Nothing' if nothing is
  -- there. Throws if something else is there, e.g. a directory.
  taskFileSize :: OsPath -> m (Maybe FileSize)

  -- | Says that 'taskFileSize' will be asked for these paths, so that the
  -- answers can be fetched at once rather than one after another
  -- (bootstrap-compute #1742). It changes no answer: a path that is not asked
  -- ahead, or whose question failed, is asked by 'taskFileSize' itself.
  askAhead :: [OsPath] -> m ()
  askAhead _ = pure ()

-- | Whether the task file exists. See 'taskFileSize'.
doesTaskFileExist :: MonadTaskFiles m => OsPath -> m Bool
doesTaskFileExist = fmap isJust . taskFileSize

-- | 'taskFileSize' with one statx call, following symlinks. The call need not
-- reach the servers that hold the file's data (@AT_STATX_DONT_SYNC@, see
-- @cbits/task_file_size.c@): on Lustre, a plain stat fetches the size from
-- them, which cost 10-70 ms a file on Expanse's scratch, and minutes for the
-- thousands of files a task map checks (bootstrap-compute #1344). Existence and
-- type are exact; the size is the file's size at its last close.
statTaskFile :: OsPath -> IO (Maybe FileSize)
statTaskFile path = statTaskEntry path >>= \case
  RegularFile size -> pure (Just size)
  NoEntry          -> pure Nothing
  OtherEntry       -> ioError $ userError $ "Task file is not a regular file: " <> show path

-- | What is at a path, as 'statTaskFile' sees it (one statx call, the same flags).
data TaskEntry = RegularFile FileSize | OtherEntry | NoEntry
  deriving stock (Show, Eq)

statTaskEntry :: OsPath -> IO TaskEntry
statTaskEntry path =
  useAsCString (getPosixString (getOsString path)) $ \cPath ->
  alloca $ \sizePtr -> do
    r <- c_taskFileSize cPath sizePtr
    case r of
      1 -> RegularFile . fromIntegral <$> peek sizePtr
      0 -> pure OtherEntry
      _ -> do
        errno <- getErrno
        let e = errnoToIOError "statTaskEntry" errno Nothing (Just (show path))
        if isDoesNotExistError e then pure NoEntry else throwIO e

foreign import ccall safe "hyperion_scheduler_task_file_size"
  c_taskFileSize :: CString -> Ptr Int64 -> IO CInt

-- | Task files as the scheduler sees them while building a task map: each path
-- is stat'ed once, and node-local paths are absent. Such a file from before
-- the run is unknown to the file service, which could not hand it to a
-- consumer; the filesystem would only show the building node's local storage.
-- With the config's 'Hyperion.Scheduler.Config.localMirror' (bootstrap-compute
-- #1808), a node-local path is looked for in the mirror instead: an earlier run
-- copied it there, and the file service fetches it from there. The mirror is
-- listed once, before the task map's checks ('listTaskFiles'), and node-local
-- paths are answered from that list: a point has ~800,000 node-local paths at
-- O(2) nmax 14, and asking Lustre about each one at its mirror path made a cold
-- point's task map 60-90 s slower, with nothing in the mirror to find
-- (#1808, Expanse 56456787).
newtype TaskFilesT m a = MkTaskFilesT (ReaderT TaskFilesEnv m a)
  deriving newtype (Functor, Applicative, Monad, MonadIO, MonadFail, MonadThrow,
                    MonadCatch, MonadMask)

data TaskFilesEnv = MkTaskFilesEnv
  { lookUp      :: OsPath -> Lookup
    -- ^ Where the filesystem is asked about a path, or the answer when it is known without asking.
  , sizesRef    :: IORef (Map OsPath (Maybe FileSize))
  , countsRef   :: IORef TaskFileCounts
  }

-- | (bootstrap-compute #1705) What a 'TaskFilesT' run asked the filesystem: how many paths it stat'ed, how many of them were
-- there, and the wall time of those calls (for a batch asked at once by 'askAhead', the batch's). A task map at O(2) nmax 14 takes ~180 s before its first task (#1703), and its
-- file checks are one call at a time; these counts say how much of that they are.
data TaskFileCounts = MkTaskFileCounts
  { filesStated :: !Int
  , filesFound  :: !Int
  , statNanos   :: !Integer
  }
  deriving stock (Show, Eq)

-- | How a 'TaskFilesT' run answers about a path.
data Lookup
  = AskAt OsPath
    -- ^ ask the filesystem at this path (once; the answer is kept)
  | Known (Maybe FileSize)
    -- ^ the answer, known without asking (a node-local path without a mirror, or with an empty one: absent)
  | Listed (Maybe FileSize)
    -- ^ the answer from a list made ahead (a node-local path: what the mirror's list holds), worked out once a path and kept:
    -- finding a path in the list costs more than finding the kept answer (#1808)

instance MonadTrans TaskFilesT where
  lift = MkTaskFilesT . lift

instance MonadIO m => MonadTaskFiles (TaskFilesT m) where
  taskFileSize path = MkTaskFilesT $ do
    env <- ask
    case env.lookUp path of
     Known size -> pure size
     Listed listed -> liftIO $ do
      sizes <- readIORef env.sizesRef
      case Map.lookup path sizes of
        Just size -> pure size
        Nothing -> do
          atomicModifyIORef' env.sizesRef (\m -> (Map.insert path listed m, ()))
          pure listed
     AskAt at -> liftIO $ do
      sizes <- readIORef env.sizesRef
      case Map.lookup path sizes of
        Just size -> pure size
        Nothing -> do
          t0 <- getMonotonicTimeNSec
          size <- statTaskFile at
          t1 <- getMonotonicTimeNSec
          atomicModifyIORef' env.sizesRef (\m -> (Map.insert path size m, ()))
          atomicModifyIORef' env.countsRef (\c -> (MkTaskFileCounts
            { filesStated = c.filesStated + 1
            , filesFound  = c.filesFound + (if isJust size then 1 else 0)
            , statNanos   = c.statNanos + toInteger (t1 - t0) }, ()))
          pure size
  askAhead paths = MkTaskFilesT $ do
    env <- ask
    liftIO $ do
      sizes <- readIORef env.sizesRef
      let new = Set.toList $ Set.fromList [ (p, at) | p <- paths, AskAt at <- [env.lookUp p], Map.notMember p sizes ]
      -- one question gains nothing from a thread; 'taskFileSize' asks it
      unless (null (drop 1 new)) $ do
        t0 <- getMonotonicTimeNSec
        -- an error (not a regular file, ...) is left for 'taskFileSize', which asks again and throws it
        answers <- concurrently' maxAsks [ (p,) <$> try @IOException (statTaskFile at) | (p, at) <- new ]
        t1 <- getMonotonicTimeNSec
        let known = Map.fromList [ (p, size) | (p, Right size) <- answers ]
        atomicModifyIORef' env.sizesRef (\m -> (Map.union m known, ()))
        atomicModifyIORef' env.countsRef (\c -> (MkTaskFileCounts
          { filesStated = c.filesStated + length new
          , filesFound  = c.filesFound + length (filter isJust (Map.elems known))
          , statNanos   = c.statNanos + toInteger (t1 - t0) }, ()))

-- | How many files 'askAhead' asks the filesystem about at a time. The questions wait for a server (Lustre's metadata server),
-- so this is not tied to the node's cores.
maxAsks :: Int
maxAsks = 16

-- | The actions on up to k threads at once, and their results in the actions' order.
concurrently' :: Int -> [IO a] -> IO [a]
concurrently' k actions = do
  next <- newMVar (zip [0 :: Int ..] actions)
  let
    worker acc = modifyMVar next (\as -> pure (drop 1 as, take 1 as)) >>= \case
      [(i, act)] -> act >>= \a -> worker ((i, a) : acc)
      _          -> pure acc
  Map.elems . Map.fromList . concat <$> replicateConcurrently (min k (length actions)) (worker [])

instance Static (MonadTaskFiles (TaskFilesT IO)) where
  closureDict = static Dict

-- | Build task maps with the task files of the scheduler with this config.
runTaskFiles :: MonadIO m => Config -> TaskFilesT m a -> m a
runTaskFiles config m = fst <$> runTaskFilesCounted config m

-- | 'runTaskFiles', with what it asked the filesystem (the mirror's list included).
runTaskFilesCounted :: MonadIO m => Config -> TaskFilesT m a -> m (a, TaskFileCounts)
runTaskFilesCounted config m = do
  (mirrored, listed) <- liftIO $ listMirror config
  runTaskFilesCountedFrom listed (lookUpFor config mirrored) m

-- | How 'runTaskFiles' answers about a path: a path that is not node-local is asked where it is; a node-local one is
-- answered from the list of the config's mirror ('listMirror', bootstrap-compute #1808), keyed by 'mirrorPath': absent
-- unless an earlier run left its copy there; its mirror path is worked out once (when first asked). Without a mirror, or with
-- an empty one (a cold start), every node-local path is absent and its mirror path is not worked out at all.
lookUpFor :: Config -> Map OsPath FileSize -> OsPath -> Lookup
lookUpFor config mirrored
  | Map.null mirrored = \path -> if local path then Known Nothing else AskAt path
  | otherwise         = \path -> if local path then Listed (inMirror path) else AskAt path
  where
    local = isLocalPath config
    inMirror path = mirrorPath config path >>= \m -> Map.lookup (normalise m) mirrored

-- | The regular files in the config's mirror ('listTaskFiles'), with what listing them asked the filesystem; none without a
-- mirror.
listMirror :: Config -> IO (Map OsPath FileSize, TaskFileCounts)
listMirror config = case config.localMirror of
  Nothing -> pure (Map.empty, noCounts)
  Just mirror -> do
    t0 <- getMonotonicTimeNSec
    (files, entries) <- listTaskFiles mirror
    t1 <- getMonotonicTimeNSec
    pure (files, MkTaskFileCounts { filesStated = entries, filesFound = Map.size files, statNanos = toInteger (t1 - t0) })

-- | The regular files under a folder, at any depth, by 'normalise'd path, with their sizes as 'statTaskFile' gives them, and
-- the number of entries stat'ed. An absent folder has none. Each folder's entries are asked 'maxAsks' at a time.
-- A file being written meanwhile is listed or not; the mirror's copier writes under a temporary name and renames, so a
-- listed file under its final name is a whole copy (a temporary one is listed too, under a name nobody asks for).
listTaskFiles :: OsPath -> IO (Map OsPath FileSize, Int)
listTaskFiles = go
  where
    go dir = try @IOException (listDirectory dir) >>= \case
      Left e | isDoesNotExistError e -> pure (Map.empty, 0)
             | otherwise             -> throwIO e
      Right names -> do
        let paths = [ dir </> n | n <- names ]
        entries <- concurrently' maxAsks [ (p,) <$> statTaskEntry p | p <- paths ]
        below <- mapM go [ p | (p, OtherEntry) <- entries ]
        pure ( Map.unions (Map.fromList [ (normalise p, size) | (p, RegularFile size) <- entries ] : map fst below)
             , length paths + sum (map snd below) )

-- | 'runTaskFiles', answering the paths for which @knownAbsent@ holds as
-- absent. Prefer 'runTaskFiles': a node-local path must be absent or mirrored.
runTaskFilesWith :: MonadIO m => (OsPath -> Bool) -> TaskFilesT m a -> m a
runTaskFilesWith knownAbsent m = fst <$> runTaskFilesCountedWith knownAbsent m

runTaskFilesCountedWith :: MonadIO m => (OsPath -> Bool) -> TaskFilesT m a -> m (a, TaskFileCounts)
runTaskFilesCountedWith knownAbsent =
  runTaskFilesCountedFrom noCounts (\p -> if knownAbsent p then Known Nothing else AskAt p)

noCounts :: TaskFileCounts
noCounts = MkTaskFileCounts 0 0 0

-- | A 'TaskFilesT' run with the given lookup, its counts starting from the given ones.
runTaskFilesCountedFrom :: MonadIO m => TaskFileCounts -> (OsPath -> Lookup) -> TaskFilesT m a -> m (a, TaskFileCounts)
runTaskFilesCountedFrom counts0 lookUp (MkTaskFilesT m) = do
  sizesRef <- liftIO $ newIORef Map.empty
  countsRef <- liftIO $ newIORef counts0
  a <- runReaderT m MkTaskFilesEnv { lookUp, sizesRef, countsRef }
  counts <- liftIO $ readIORef countsRef
  pure (a, counts)
