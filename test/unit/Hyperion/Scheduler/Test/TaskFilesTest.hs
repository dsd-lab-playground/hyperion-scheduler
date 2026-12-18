{-# LANGUAGE OverloadedRecordDot #-}
-- | What 'statTaskFile' reports for a regular file, an empty one, a missing
-- path, a path under a regular file, a directory and symbolic links, and what
-- 'runTaskFilesWith' remembers and treats as absent.
-- Uses a temporary directory.
module Hyperion.Scheduler.Test.TaskFilesTest where

import Control.Exception            (AssertionFailed (..), IOException, throwIO,
                                     try)
import Control.Monad                (unless)
import Control.Monad.Catch          qualified as Catch
import Control.Monad.IO.Class       (liftIO)
import Data.Either                  (isLeft)
import Data.Maybe                   (isJust)
import Hyperion.OsString            (fromString)
import Hyperion.Scheduler.TaskFiles (MonadTaskFiles (..), TaskFileCounts (..),
                                     TaskFilesT, runTaskFilesCountedWith,
                                     runTaskFilesWith,
                                     statTaskFile)
import System.Directory             (createDirectory, createFileLink,
                                     getTemporaryDirectory,
                                     removeDirectoryRecursive, removeFile)
import System.FilePath              ((</>))

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

runTest :: IO ()
runTest = do
  tmp <- getTemporaryDirectory
  let dir = tmp </> "hyperion-scheduler-task-files-test"
  removeIfPresent dir
  createDirectory dir
  writeFile (dir </> "file") (replicate 5000 'x')
  fileSize <- statTaskFile (fromString (dir </> "file"))
  missing <- statTaskFile (fromString (dir </> "missing"))
  directory <- try @IOException $ statTaskFile (fromString dir)
  writeFile (dir </> "empty") ""
  empty <- statTaskFile (fromString (dir </> "empty"))
  underFile <- try @IOException $ statTaskFile (fromString (dir </> "file" </> "child"))
  createFileLink (dir </> "file") (dir </> "link")
  createFileLink (dir </> "nowhere") (dir </> "dangling")
  link <- statTaskFile (fromString (dir </> "link"))
  dangling <- statTaskFile (fromString (dir </> "dangling"))
  let
    file = fromString (dir </> "file")
    other = fromString (dir </> "other")
  writeFile (dir </> "other") "abc"
  sizes <- runTaskFilesWith (== other) $ do
    first <- taskFileSize file
    -- Removed behind its back: the first answer stands.
    liftIO $ removeFile (dir </> "file")
    second <- taskFileSize file
    absent <- taskFileSize other
    pure (first, second, absent)
  -- #1742: 40 paths asked ahead (every third missing, one a directory), then removed or made behind its back: 'taskFileSize'
  -- gives the answers of the time they were asked, a path known to be absent stays absent, and the directory is still an error
  let
    many = [ dir </> ("many" <> show i) | i <- [1 .. 40 :: Int] ]
    sizeOf (i :: Int) = if i `mod` 3 == 0 then Nothing else Just (fromIntegral i)
  mapM_ (\(i, f) -> mapM_ (\n -> writeFile f (replicate n 'x')) (fromIntegral <$> sizeOf i)) (zip [1 ..] many)
  ((ahead, dirAhead), counts) <- runTaskFilesCountedWith (== other) $ do
    askAhead (map fromString (dir : many) <> [other])
    liftIO $ mapM_ (\f -> writeFile f "changed") many
    answers <- mapM (taskFileSize . fromString) many
    absent <- taskFileSize other
    bad <- try' (taskFileSize (fromString dir))
    pure ((answers, absent), bad)
  removeDirectoryRecursive dir
  expect "paths asked ahead are answered as they were then" $ ahead == (map sizeOf [1 .. 40], Nothing)
  expect "a directory asked ahead is still an error" $ isLeft dirAhead
  expect "paths asked ahead are counted once" $ counts.filesFound == length (filter (isJust . sizeOf) [1 .. 40])
  expect "a regular file has its size" $ fileSize == Just 5000
  expect "a missing path has no size" $ missing == Nothing
  expect "a directory is an error" $ isLeft directory
  expect "an empty file has size 0" $ empty == Just 0
  -- ENOTDIR is not "does not exist" for GHC: an error, as with getFileStatus before
  expect "a path under a regular file is an error" $ isLeft underFile
  expect "a symbolic link has its target's size" $ link == Just 5000
  expect "a dangling symbolic link has no size" $ dangling == Nothing
  expect "a path is stat'ed once, a path known to be absent never" $
    sizes == (Just 5000, Just 5000, Nothing)
  putStrLn "All TaskFiles tests passed."
  where
    try' :: TaskFilesT IO a -> TaskFilesT IO (Either IOException a)
    try' = Catch.try
    removeIfPresent d = () <$ try @IOException (removeDirectoryRecursive d)
