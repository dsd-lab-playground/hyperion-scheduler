{-# LANGUAGE OverloadedRecordDot #-}

-- | Which files a request to delete removes, on two nodes that share one
-- directory. Uses a temporary directory.
module Hyperion.Scheduler.Test.DeleteFilesTest (runTest) where

import Control.Exception              (AssertionFailed (..), throwIO)
import Control.Monad                  (forM_, unless)
import Control.Monad.IO.Class         (liftIO)
import Control.Monad.Reader           (lift, local)
import Data.Map.Strict                qualified as Map
import Data.Set                       qualified as Set
import Hyperion.Job                   (jobWorkerLauncherMap, runJobLocal')
import Hyperion.OsPath                ((</>))
import Hyperion.OsString              (fromString)
import Hyperion.Scheduler.Config      (Config (..))
import Hyperion.Scheduler.FilePath    (VirtualFilePath (..))
import Hyperion.Scheduler.FileService (Response (..), deleteFilesFromAllNodes,
                                       registerFilesOnNode, reserveFilesOnNode,
                                       withFileService)
import Hyperion.Scheduler.RemoteUtil  (getJobNodes)
import Hyperion.Scheduler.Types       (Node (address))
import Hyperion.WorkerCpuPool         (WorkerAddr (..))
import System.Directory               (createDirectoryIfMissing, doesPathExist,
                                       getTemporaryDirectory,
                                       removePathForcibly)
import System.FilePath                qualified as FilePath

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

runTest :: IO ()
runTest = do
  tmp <- getTemporaryDirectory
  let dir = tmp FilePath.</> "hyperion-scheduler-delete-files-test"
  removePathForcibly dir
  createDirectoryIfMissing True dir
  let
    config = MkConfig
      { nodeMemory           = 1000
      , nodeLocalStorageSize = 1000
      , localStoragePath     = fromString dir
      , reportInterval       = 60
      }
    file name = VirtualFilePath (fromString dir </> fromString name)
    first  = LocalHost (fromString "first")
    second = LocalHost (fromString "second")
    twoNodes env = env { jobWorkerLauncherMap = Map.fromList
      [ (node, launcher) | launcher <- Map.elems (jobWorkerLauncherMap env), node <- [first, second] ] }
    answers = Map.fromList . zip [first, second]
  forM_ ["on-first", "stuck", "on-second", "used", "leftover"] $ \name -> writeFile (dir FilePath.</> name) ""
  (reserved, unknown, used, deleted, reservedAgain) <- runJobLocal' $ local twoNodes $ do
    nodes <- getJobNodes config
    unless (map (.address) nodes == [first, second]) $ error $ "expected two nodes: " <> show nodes
    withFileService config nodes $ \service -> lift $ do
      let
        reserve node inputs sizes =
          reserveFilesOnNode service (Map.fromList sizes) (Set.fromList inputs) node
        register node sizes = registerFilesOnNode service (Map.fromList sizes) node
        delete = deleteFilesFromAllNodes service . map file
        onFirst = [(file "on-first", 800)]
        onSecond = [(file "stuck", 100), (file "on-second", 100), (file "used", 1)]
      reserved <- sequence [reserve first [] onFirst, reserve second [file "used"] onSecond]
      _ <- register first onFirst
      _ <- register second onSecond
      -- A directory in the place of a file cannot be deleted.
      liftIO $ do
        removePathForcibly (dir FilePath.</> "stuck")
        createDirectoryIfMissing True (dir FilePath.</> "stuck")
      unknown <- delete ["leftover"]
      used <- delete ["used"]
      deleted <- delete ["on-first", "stuck", "on-second"]
      -- There is room for it only if the node has taken the deleted file off its books.
      reservedAgain <- reserve first [] [(file "new", 900)]
      pure (reserved, unknown, used, deleted, reservedAgain)
  expect "the files are reserved" $ all (== ReserveSuccess) reserved
  expect "to have nothing to delete is no failure" $ unknown == answers [FileDeleted, FileDeleted]
  expect "deleting a file in use fails" $ used == answers [FileDeleted, FileDeleteError]
  expect "each node deletes the files that it has, and tells if it fails" $
    deleted == answers [FileDeleted, FileDeleteError]
  expect "the space of deleted files is free again" $ reservedAgain == ReserveSuccess
  left <- mapM (doesPathExist . (dir FilePath.</>)) ["on-first", "on-second", "used", "leftover"]
  expect "those files are gone, also after a failure; one in use and one that no node knows of are left" $
    left == [False, False, True, True]
  removePathForcibly dir
  putStrLn "All file deletion tests passed."
