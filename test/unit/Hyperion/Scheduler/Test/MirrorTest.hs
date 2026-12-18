{-# LANGUAGE OverloadedRecordDot #-}
-- | bootstrap-compute #1808: the mirror of node-local storage ('Hyperion.Scheduler.Config.localMirror'). Where a node-local path
-- is mirrored; that the task map finds a node-local file in the mirror and accepts it as an input from before the run; and the
-- node's file operations on a temporary directory: a task's output copied, a copy deleted with its file, a file deleted before
-- its copy not copied, and a mirrored file restored into a fresh local root (a new job's).
module Hyperion.Scheduler.Test.MirrorTest where

import Control.Exception                                   (AssertionFailed (..),
                                                            SomeException,
                                                            throwIO, try)
import Control.Monad                                       (unless, void)
import Data.Either                                         (isRight)
import Data.Map.Strict                                     qualified as Map
import Data.Set                                            qualified as Set
import Hyperion.OsString                                   (fromString)
import Hyperion.Scheduler.Config                           (Config (..))
import Hyperion.Scheduler.FilePath                         (VirtualFilePath (..),
                                                            mirrorPath)
import Hyperion.Scheduler.FileService.NodeLocalFileManager (DownloadFileResult (..),
                                                            MirrorRequest (..),
                                                            mirrorRequestIO,
                                                            restoreFile)
import Hyperion.Scheduler.RunTasks                         (buildCleanupDependenciesMap)
import Hyperion.Scheduler.Task.TaskMap                     (validateNodeLocalInputs)
import Hyperion.Scheduler.TaskFiles                        (MonadTaskFiles (..),
                                                            TaskFileCounts (..),
                                                            runTaskFiles,
                                                            runTaskFilesCounted)
import Hyperion.Scheduler.Test.TaskMapTest                 (taskMapOf, testTask)
import System.Directory                                    (createDirectoryIfMissing,
                                                            doesFileExist,
                                                            getTemporaryDirectory,
                                                            removeDirectoryRecursive,
                                                            removeFile)
import System.FilePath                                     (takeDirectory, (</>))

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

configWith :: FilePath -> Maybe FilePath -> Config
configWith local mirror = MkConfig
  { nodeMemory           = 0
  , nodeLocalStorageSize = 0
  , localStoragePath     = fromString local
  , reportInterval       = 1
  , localMirror          = fromString <$> mirror
  }

runTest :: IO ()
runTest = do
  -- where a path is mirrored
  let
    config = configWith "/local/job_1" (Just "/work/scratch")
    noMirror = configWith "/local/job_1" Nothing
  expect "a node-local path is mirrored at its place under the local root" $
    mirrorPath config (fromString "/local/job_1/blocks/x/lambdaOrder_3/a.bin")
      == Just (fromString "/work/scratch/blocks/x/lambdaOrder_3/a.bin")
  expect "the same under a path written differently" $
    mirrorPath config (fromString "/local//job_1/./blocks/a") == Just (fromString "/work/scratch/blocks/a")
  expect "a shared path and the local root itself are not mirrored" $
    mirrorPath config (fromString "/work/json/parts/p") == Nothing && mirrorPath config (fromString "/local/job_1") == Nothing
  expect "a path beside the local root is not mirrored" $ mirrorPath config (fromString "/local/job_10/a") == Nothing
  expect "nothing is mirrored without a mirror" $ mirrorPath noMirror (fromString "/local/job_1/a") == Nothing

  -- the task map: a node-local input from before the run is valid only with a mirror; cleanup counts node-local files only
  let
    table = fromString "/local/job_1/blocks/t"
    part = fromString "/work/json/parts/p"
    chunker = testTask "C" [table] [part]
    valid c = isRight (validateNodeLocalInputs c (taskMapOf chunker) :: Either SomeException ())
    writer = testTask "W" [] [table]
    counts = buildCleanupDependenciesMap config $
      Map.fromList [(writer, Set.empty), (chunker, Set.singleton writer)]
  expect "a node-local input from before the run is valid with a mirror" $ valid config
  expect "and invalid without one" $ not (valid noMirror)
  expect "a node-local file is counted for its producer and reader, a part is not" $
    Map.lookup (VirtualFilePath table) counts == Just 2 && Map.notMember (VirtualFilePath part) counts

  -- the node's file operations, on disk
  tmp <- getTemporaryDirectory
  let
    dir = tmp </> "hyperion-scheduler-mirror-test"
    local1 = dir </> "local1"
    local2 = dir </> "local2"
    mirror = dir </> "mirror"
    rel = "blocks" </> "lambdaOrder_2" </> "a.bin"
    copyOf = mirror </> rel
    io l r = void (mirrorRequestIO (fromString l) (fromString mirror) r)
  removeIfPresent dir
  createDirectoryIfMissing True (takeDirectory (local1 </> rel))
  writeFile (local1 </> rel) (replicate 3000 'r')
  io local1 (MirrorCopy (fromString (local1 </> rel)))
  copied <- readFile copyOf
  expect "a task's output is copied to the mirror, folders made" $ copied == replicate 3000 'r'
  -- the task map of a new run (a new local root) finds it there, with its size
  found <- runTaskFiles (configWith local2 (Just mirror)) $
    (,) <$> taskFileSize (fromString (local2 </> rel)) <*> taskFileSize (fromString (local2 </> "blocks" </> "missing"))
  absent <- runTaskFiles (configWith local1 Nothing) $ taskFileSize (fromString (local1 </> rel))
  expect "a new run's task map finds a node-local file in the mirror" $ found == (Just 3000, Nothing)
  expect "without a mirror it is absent, though on this node's disk" $ absent == Nothing
  -- the mirror is listed once (#1808, 56456787): a path written differently is found, a copier's temporary copy is not
  -- the file, a shared path is still asked where it is, and an absent or empty mirror asks nothing about node-local paths
  writeFile (mirror </> "blocks" </> "lambdaOrder_2" </> "b.bin.tmp-x1") "partial"
  writeFile (dir </> "shared.bin") "shared"
  (listed, listedCounts) <- runTaskFilesCounted (configWith local2 (Just mirror)) $ mapM (taskFileSize . fromString)
    [ local2 </> "blocks" </> "." </> "lambdaOrder_2" </> "a.bin", local2 </> "blocks" </> "lambdaOrder_2" </> "b.bin"
    , dir </> "shared.bin", dir </> "missing.bin" ]
  expect "listed mirror: found as written differently, a temporary copy is not the file, shared paths asked" $
    listed == [Just 3000, Nothing, Just 6, Nothing]
  expect "listed mirror: its two files found, the shared paths asked one by one" $
    listedCounts.filesFound == 2 + 1 && listedCounts.filesStated == 4 + 2
  (cold, coldCounts) <- runTaskFilesCounted (configWith local2 (Just (dir </> "no-mirror-yet"))) $
    taskFileSize (fromString (local2 </> rel))
  expect "an absent mirror: absent, nothing asked" $ cold == Nothing && coldCounts.filesStated == 0
  removeFile (mirror </> "blocks" </> "lambdaOrder_2" </> "b.bin.tmp-x1")
  removeFile (dir </> "shared.bin")
  -- a new job's node restores it
  restored <- restoreFile (fromString local2) (fromString mirror) (fromString (local2 </> rel))
  back <- readFile (local2 </> rel)
  expect "a mirrored file is restored into a fresh local root" $ restored == DownloadSuccess 3000 && back == copied
  bad <- restoreFile (fromString local2) (fromString mirror) (fromString (local2 </> "blocks" </> "missing"))
  expect "a file missing from the mirror fails its fetch" $ bad == DownloadError
  -- the run deletes it: its copy goes too
  removeFile (local1 </> rel)
  io local1 (MirrorRemove (fromString (local1 </> rel)))
  gone <- not <$> doesFileExist copyOf
  expect "a deleted file's copy is deleted" gone
  -- a file deleted before its copy starts is not copied; a copy request then a delete leaves no copy
  io local1 (MirrorCopy (fromString (local1 </> rel)))
  skipped <- not <$> doesFileExist copyOf
  expect "a file deleted before its copy is not copied" skipped
  writeFile (local1 </> rel) "again"
  io local1 (MirrorCopy (fromString (local1 </> rel)))
  removeFile (local1 </> rel)
  io local1 (MirrorRemove (fromString (local1 </> rel)))
  io local1 (MirrorRemove (fromString (local1 </> rel)))
  none <- not <$> doesFileExist copyOf
  expect "copy, then delete twice (two holders): no copy left, no error" none
  removeDirectoryRecursive dir
  where
    removeIfPresent d = void (try @SomeException (removeDirectoryRecursive d))
