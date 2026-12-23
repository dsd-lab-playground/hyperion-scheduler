{-# LANGUAGE LambdaCase          #-}
{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | Copies of files between two nodes that are both this machine, over real
-- connections: what arrives, and what happens when a copy fails. Uses a temporary
-- directory.
--
-- A file under @/proc@ says that it has 0 bytes, but has more when it is read. So
-- a copy of it always fails: the receiver does not get as many bytes as it was
-- promised.
module Hyperion.Scheduler.Test.FileCopiesTest (runTest) where

import Control.Concurrent                          (newEmptyMVar, putMVar,
                                                    takeMVar)
import Control.Distributed.Process                 (Process, spawnLocal)
import Control.Distributed.Process.Async           (AsyncResult (..))
import Control.Exception                           (AssertionFailed (..),
                                                    SomeException, throwIO)
import Control.Monad                               (unless, void)
import Control.Monad.Catch                         (bracket, try)
import Control.Monad.IO.Class                      (liftIO)
import Control.Monad.Reader                        (lift, local)
import Data.ByteString                             qualified as B
import Data.Either                                 (isLeft)
import Data.IORef                                  (modifyIORef', newIORef,
                                                    readIORef)
import Data.List                                   (isInfixOf, sort)
import Data.Map.Strict                             qualified as Map
import Data.Set                                    qualified as Set
import Hyperion                                    (Job, JobEnv, WorkerAddr)
import Hyperion.Job                                (jobWorkerLauncherMap,
                                                    runJobLocal')
import Hyperion.OsPath                             (OsPath)
import Hyperion.OsString                           (fromString)
import Hyperion.Scheduler.Config                   (Config (..))
import Hyperion.Scheduler.FilePath                 (ClusterFilePath (..))
import Hyperion.Scheduler.FileService              (Response (..),
                                                    fetchFilesToNode,
                                                    withFileService)
import Hyperion.Scheduler.FileService.FileSender   (FileSender,
                                                    FileSenderConfig (..),
                                                    FileSenders (..), download,
                                                    withFileSenders)
import Hyperion.Scheduler.FileService.FileStream   (FileOffer (..),
                                                    FileStreamFailed,
                                                    getListenAddress,
                                                    receiveOfferedFile,
                                                    sendToOneReceiver)
import Hyperion.Scheduler.FileService.RetryTimeout (RetryTimeoutPolicy (..),
                                                    runWithRetryTimeout)
import Hyperion.Scheduler.RemoteUtil               (getJobNodes)
import Hyperion.Scheduler.Types                    (FileSize (..),
                                                    Node (address))
import Hyperion.WorkerCpuPool                      (WorkerAddr (..))
import Network.Socket                              (Family (AF_INET),
                                                    SockAddr (..),
                                                    SocketType (Stream), close,
                                                    connect, defaultProtocol,
                                                    socket)
import Network.Socket.ByteString                   (recv)
import System.Directory                            (createDirectoryIfMissing,
                                                    createFileLink,
                                                    getTemporaryDirectory,
                                                    listDirectory,
                                                    removePathForcibly)
import System.FilePath                             ((</>))
import System.IO                                   (Handle,
                                                    IOMode (..), hClose,
                                                    openBinaryFile)
import System.Posix.Files                          (fileMode, getFileStatus,
                                                    intersectFileModes,
                                                    setFileMode)
import System.Timeout                              qualified as Timeout

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | Longer than several of the pieces in which a file is sent, and not a
-- multiple of their size. Each piece is different.
longContents :: B.ByteString
longContents = fst $ B.unfoldrN 1_000_003 (\n -> Just (fromIntegral (n * n `div` 251), n + 1)) (0 :: Int)

first, second :: WorkerAddr
first  = LocalHost (fromString "first")
second = LocalHost (fromString "second")

-- | Run the job with two nodes, which are both this machine. Fails if it takes
-- more than a minute.
runOnTwoNodes :: Job a -> IO a
runOnTwoNodes job =
  Timeout.timeout 60_000_000 (runJobLocal' $ local twoNodes job) >>= \case
    Nothing     -> throwIO $ AssertionFailed "FAILED: the copies end"
    Just result -> pure result
  where
    twoNodes :: JobEnv -> JobEnv
    twoNodes env = env { jobWorkerLauncherMap = Map.fromList
      [ (node, launcher) | launcher <- Map.elems (jobWorkerLauncherMap env), node <- [first, second] ] }

withSenderOnSecond :: (FileSender -> Process a) -> Job a
withSenderOnSecond use =
  withFileSenders MkFileSenderConfig { maxDownloadRequests = Just 16, timeout = Nothing } [second] $
    \(FileSenders senders) -> lift $ use $ senders Map.! second

-- | Make a new, empty directory.
makeEmptyDirectory :: FilePath -> IO ()
makeEmptyDirectory dir = do
  removePathForcibly dir
  createDirectoryIfMissing True dir

-- | Copy the file, with two more tries if it fails, and do the given action
-- before each of these. Also returns how often it was done.
downloadWithRetries :: FileSender -> OsPath -> OsPath -> IO () -> Process (AsyncResult (Maybe FileSize), Int)
downloadWithRetries sender source dest beforeRetry = do
  numRetriesRef <- liftIO $ newIORef 0
  result <- runWithRetryTimeout
    MkRetryTimeoutPolicy { maxRetryCount = 2, initialTimeout = Just 20 }
    (\_ _ -> liftIO $ modifyIORef' numRetriesRef succ >> beforeRetry)
    (download 0 sender source dest)
  numRetries <- liftIO $ readIORef numRetriesRef
  pure (result, numRetries)

testContents :: FilePath -> IO ()
testContents dir = do
  makeEmptyDirectory dir
  B.writeFile (dir </> "long") longContents
  setFileMode (dir </> "long") 0o644
  B.writeFile (dir </> "empty") B.empty
  B.writeFile (dir </> "old") $ B.replicate 2_000_000 1
  sizes <- runOnTwoNodes $ withSenderOnSecond $ \sender -> do
    let copy source dest = download 0 sender (fromString $ dir </> source) (fromString $ dir </> dest)
    sequence
      [ copy "long" ("new-directory" </> "long"), copy "empty" "empty-copy", copy "long" "old", copy "missing" "missing-copy" ]
  expect "a copy returns the size of the file, or that there is none" $
    sizes == [Just $ FileSize 1_000_003, Just 0, Just $ FileSize 1_000_003, Nothing]
  copies <- mapM (B.readFile . (dir </>)) ["new-directory" </> "long", "empty-copy", "old"]
  expect "the copies have the contents of the files, also in place of an older file" $
    copies == [longContents, B.empty, longContents]
  mode <- fileMode <$> getFileStatus (dir </> "new-directory" </> "long")
  expect "a copy can be read and written by its owner only" $ mode `intersectFileModes` 0o777 == 0o600
  left <- sort <$> listDirectory dir
  expect "nothing else is left" $ left == ["empty", "empty-copy", "long", "new-directory", "old"]

testRetries :: FilePath -> IO ()
testRetries dir = do
  let
    sources = dir </> "sources"
    dests   = dir </> "dests"
    linkTo target link = removePathForcibly link >> createFileLink target link
    good = sources </> "good"
    wrongSizeAtFirst = sources </> "wrong-size-at-first"
    lockedAtFirst = sources </> "locked-at-first"
    wrongSize = "/proc/version"
  makeEmptyDirectory sources
  makeEmptyDirectory dests
  B.writeFile good longContents
  linkTo wrongSize wrongSizeAtFirst
  B.writeFile lockedAtFirst longContents
  setFileMode lockedAtFirst 0
  B.writeFile (dests </> "kept") longContents
  (receiverFailed, senderFailed, missing, alwaysFails) <- runOnTwoNodes $ withSenderOnSecond $ \sender -> do
    let copy source dest = downloadWithRetries sender (fromString source) (fromString $ dests </> dest)
    receiverFailed <- copy wrongSizeAtFirst "one" $ linkTo good wrongSizeAtFirst
    senderFailed <- copy lockedAtFirst "two" $ setFileMode lockedAtFirst 0o600
    missing <- copy (sources </> "missing") "three" $ pure ()
    alwaysFails <- mapM (\dest -> copy wrongSize dest $ pure ()) ["four", "kept"]
    pure (receiverFailed, senderFailed, missing, alwaysFails)
  expect "a copy that fails for the receiver is tried again" $ succeededAtSecondTry receiverFailed
  expect "a copy that fails for the sender is tried again" $ succeededAtSecondTry senderFailed
  expect "a file that does not exist is not asked for again" $ case missing of
    (AsyncDone Nothing, 0) -> True
    _                      -> False
  expect "a copy that fails three times is an error that tells why" $ flip all alwaysFails $ \case
    (AsyncFailed reason, 2) -> "instead of 0 bytes" `isInfixOf` show reason
    _                       -> False
  left <- sort <$> listDirectory dests
  expect "a failed copy leaves no file" $ left == ["kept", "one", "two"]
  copies <- mapM (B.readFile . (dests </>)) left
  expect "after a new try the copy is right, and a failed one leaves an older file as it was" $
    all (== longContents) copies
  where
    succeededAtSecondTry = \case
      (AsyncDone (Just size), 1) -> size == 1_000_003
      _                          -> False

-- | Another program connects to the sender's port before the receiver does.
testStrayConnection :: FilePath -> IO ()
testStrayConnection dir = do
  makeEmptyDirectory dir
  B.writeFile (dir </> "file") $ B.pack [1 .. 100]
  (strayBytes, received) <- runOnTwoNodes $ lift $
    bracket (liftIO $ socket AF_INET Stream defaultProtocol) (liftIO . close) $ \stray -> do
      listenAddress <- getListenAddress
      offerVar <- liftIO newEmptyMVar
      void $ spawnLocal $ withFileInProcess (dir </> "file") ReadMode $ \file ->
        void $ sendToOneReceiver listenAddress file $ \offer -> liftIO $ do
          connect stray $ SockAddrInet (fromIntegral offer.port) offer.address
          putMVar offerVar offer
      offer <- liftIO $ takeMVar offerVar
      received <- try @_ @SomeException $
        withFileInProcess (dir </> "copy") WriteMode $ receiveOfferedFile offer
      strayBytes <- liftIO $ recv stray 1000
      pure (B.length strayBytes, received)
  expect "the first to connect is sent the file" $ strayBytes == 100
  expect "a receiver that comes second fails, and does not wait" $ isLeft received

-- | The connection ends before the whole file has arrived, as it does when the
-- sender is killed.
testShortFile :: FilePath -> IO ()
testShortFile dir = do
  makeEmptyDirectory dir
  B.writeFile (dir </> "file") $ B.pack [1 .. 100]
  received <- runOnTwoNodes $ lift $ do
    listenAddress <- getListenAddress
    offerVar <- liftIO newEmptyMVar
    void $ spawnLocal $ withFileInProcess (dir </> "file") ReadMode $ \file ->
      void $ sendToOneReceiver listenAddress file $ liftIO . putMVar offerVar
    offer <- liftIO $ takeMVar offerVar
    try @_ @FileStreamFailed $ withFileInProcess (dir </> "copy") WriteMode $
      receiveOfferedFile offer { fileSize = offer.fileSize + 1 }
  expect "a file that arrives without its end is an error" $ case received of
    Left failure -> "Received 100 bytes instead of 101 bytes" `isInfixOf` show failure
    Right ()     -> False

withFileInProcess :: FilePath -> IOMode -> (Handle -> Process a) -> Process a
withFileInProcess path mode = bracket (liftIO $ openBinaryFile path mode) (liftIO . hClose)

-- | The same through the file managers of the nodes. The nodes share one
-- directory, so a copy takes the place of its source.
testFileService :: FilePath -> IO ()
testFileService dir = do
  makeEmptyDirectory dir
  B.writeFile (dir </> "good") longContents
  createFileLink "/proc/version" (dir </> "wrong-size")
  let
    config = MkConfig
      { nodeMemory           = 1000
      , nodeLocalStorageSize = 10_000_000
      , localStoragePath     = fromString dir
      , reportInterval       = 60
      }
    onSecond name = NodeLocalFilePath second $ fromString $ dir </> name
  (fetched, failed) <- runOnTwoNodes $ do
    nodes <- getJobNodes config
    unless (map (.address) nodes == [first, second]) $ error $ "expected two nodes: " <> show nodes
    withFileService config nodes $ \service -> lift $ do
      let fetch names = fetchFilesToNode service (Set.fromList $ map onSecond names) first []
      (,) <$> fetch ["good"] <*> fetch ["wrong-size"]
  expect "a node fetches a file from another" $ fetched == FetchSuccess 1_000_003
  expect "a file that cannot be copied is named" $ failed == FetchError [onSecond "wrong-size"]
  contents <- B.readFile $ dir </> "good"
  left <- sort <$> listDirectory dir
  expect "the fetched file is right, and nothing else is left" $
    contents == longContents && left == ["good", "wrong-size"]

runTest :: IO ()
runTest = do
  tmp <- getTemporaryDirectory
  let dir = tmp </> "hyperion-scheduler-file-copies-test"
  makeEmptyDirectory dir
  testContents $ dir </> "contents"
  testRetries $ dir </> "retries"
  testStrayConnection $ dir </> "stray"
  testShortFile $ dir </> "short"
  testFileService $ dir </> "service"
  removePathForcibly dir
  putStrLn "All file copy tests passed."
