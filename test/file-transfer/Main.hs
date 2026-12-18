{-# LANGUAGE LambdaCase #-}

-- | Benchmark of FileSender between two processes (bootstrap-compute #1797).
--
-- > hyperion-scheduler-file-transfer serve PID_FILE
-- >   starts a Cloud Haskell node over TCP, runs one FileSender on it (the production
-- >   sender's configuration), writes its ProcessId to PID_FILE and serves until killed.
-- > hyperion-scheduler-file-transfer fetch PID_FILE SOURCE DEST_DIR COUNT
-- >   starts another node and downloads SOURCE (a path on the sender's side) COUNT
-- >   times at once into DEST_DIR/copy-<i>, as NodeLocalFileManager does; prints one
-- >   line per copy (seconds, bytes, MB/s) and the aggregate.
--
-- The two processes talk over network-transport-tcp, as a hyperion master and its
-- workers do, so the measured path is the one between two nodes of a run.
module Main where

import Control.Concurrent                        (threadDelay)
import Control.Concurrent.MVar                   (newEmptyMVar, putMVar,
                                                  takeMVar)
import Control.Distributed.Process               (Process, ProcessId, liftIO,
                                                  newChan, receiveChan,
                                                  spawnLocal)
import Control.Distributed.Process.Node          (initRemoteTable)
import Control.Monad                             (forM, forever)
import Data.Binary                               (decodeFile, encodeFile)
import Data.Time.Clock                           (NominalDiffTime)
import Hyperion.OsString                         (fromString)
import Hyperion.Remote                           (defaultHostNameStrategy,
                                                  runProcessLocalWithRT)
import Hyperion.Scheduler.FileService.FileSender (FileSender (..),
                                                  FileSenderConfig (..),
                                                  download, fileSenderMainLoop)
import Hyperion.Scheduler.Types                  (FileSize (..))
import Hyperion.Scheduler.Util                   (measureRealTime)
import Hyperion.WorkerCpuPool                    (WorkerAddr (..))
import System.Environment                        (getArgs)
import System.Exit                               (die)
import Text.Printf                               (printf)

-- | The production sender's configuration (Hyperion.Scheduler.FileService.withFileService).
senderConfig :: FileSenderConfig
senderConfig = MkFileSenderConfig { maxDownloadRequests = Just 16, timeout = Nothing }

serve :: FilePath -> Process ()
serve pidFile = do
  (startupSend, startupReceive) <- newChan
  _ <- spawnLocal $ fileSenderMainLoop senderConfig startupSend
  senderPid <- receiveChan startupReceive :: Process ProcessId
  liftIO $ encodeFile pidFile senderPid
  liftIO $ putStrLn $ "serving as " <> show senderPid
  forever $ liftIO $ threadDelay 1000000000

fetch :: FilePath -> FilePath -> FilePath -> Int -> Process ()
fetch pidFile source destDir count = do
  senderPid <- liftIO $ decodeFile pidFile
  let
    sender = FileSender (RemoteAddr (fromString "sender")) senderPid
    dests = [destDir <> "/copy-" <> show i | i <- [1 .. count]]
    timedDownload dest = measureRealTime $ download 0 sender (fromString source) (fromString dest)
  (wall, results) <- measureRealTime $ allAtOnce $ map timedDownload dests
  copiedBytes <- forM (zip dests results) $ \case
    (dest, (time, Just (FileSize bytes))) -> do
      liftIO $ printf "%s: %.3f s, %d bytes, %.0f MB/s\n"
        dest (seconds time) bytes (megabytesPerSecond bytes time)
      pure bytes
    (dest, (_, Nothing)) -> liftIO $ die $ dest <> ": download failed"
  let totalBytes = sum copiedBytes
  liftIO $ printf "all %d: %.3f s, %d bytes, aggregate %.0f MB/s\n"
    count (seconds wall) totalBytes (megabytesPerSecond totalBytes wall)

seconds :: NominalDiffTime -> Double
seconds = realToFrac

megabytesPerSecond :: Int -> NominalDiffTime -> Double
megabytesPerSecond bytes time = fromIntegral bytes / 1e6 / seconds time

-- | Run the actions at once, each in its own local Cloud Haskell process (as NodeLocalFileManager
-- runs each download), and return their results in order.
allAtOnce :: [Process a] -> Process [a]
allAtOnce actions = do
  resultVars <- forM actions $ \action -> do
    resultVar <- liftIO newEmptyMVar
    _ <- spawnLocal $ action >>= liftIO . putMVar resultVar
    pure resultVar
  liftIO $ mapM takeMVar resultVars

main :: IO ()
main = getArgs >>= \case
  ["serve", pidFile] -> runNode $ serve pidFile
  ["fetch", pidFile, source, destDir, count] -> runNode $ fetch pidFile source destDir (read count)
  _ -> die "usage: hyperion-scheduler-file-transfer serve PID_FILE | fetch PID_FILE SOURCE DEST_DIR COUNT"
  where
    runNode = runProcessLocalWithRT defaultHostNameStrategy initRemoteTable
