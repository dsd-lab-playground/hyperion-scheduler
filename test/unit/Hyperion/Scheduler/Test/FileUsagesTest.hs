{-# LANGUAGE LambdaCase          #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | The counts of tasks using a node's files: a change that the node's file
-- manager refuses is an error, and is not passed over. Runs a local 'Job' with
-- a file service, and uses a temporary directory.
module Hyperion.Scheduler.Test.FileUsagesTest (runTest) where

import Control.Concurrent.STM                      (atomically)
import Control.Concurrent.Utils                    (mkExclusiveLock)
import Control.Exception                           (AssertionFailed (..),
                                                    ErrorCall (..), throwIO)
import Control.Monad                               (unless)
import Control.Monad.Catch                         (try)
import Control.Monad.IO.Class                      (liftIO)
import Control.Monad.Reader                        (lift)
import Data.IORef                                  (newIORef)
import Data.List                                   (isInfixOf)
import Data.Map.Strict                             qualified as Map
import Data.Set                                    qualified as Set
import Hyperion.Job                                (runJobLocal')
import Hyperion.OsPath                             ((</>))
import Hyperion.OsString                           (fromString)
import Hyperion.Scheduler.Config                   (Config (..))
import Hyperion.Scheduler.FilePath                 (VirtualFilePath (..))
import Hyperion.Scheduler.FileService              (Response (..),
                                                    decrementActiveFileUsages,
                                                    reserveFilesOnNode,
                                                    withFileService)
import Hyperion.Scheduler.RemoteUtil               (getJobNodes)
import Hyperion.Scheduler.RunTasks.QueuedTask      (getTaskWait, newQueuedTasks)
import Hyperion.Scheduler.RunTasks.TakeTask        (handleReservationReply,
                                                    takeTask)
import Hyperion.Scheduler.RunTasks.TChangeNotifier (newChangeNotifierIO)
import Hyperion.Scheduler.TaskWait                 (Resource (..),
                                                    TaskWait (..))
import Hyperion.Scheduler.TPrioQueue               qualified as TPrioQueue
import Hyperion.Scheduler.Types                    (Node (address))
import System.Directory                            (createDirectoryIfMissing,
                                                    getTemporaryDirectory)
import System.FilePath                             qualified as FilePath

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

runTest :: IO ()
runTest = do
  tmp <- getTemporaryDirectory
  let dir = tmp FilePath.</> "hyperion-scheduler-file-usages-test"
  createDirectoryIfMissing True dir
  let
    storage = fromString dir
    config = MkConfig
      { nodeMemory           = 1000
      , nodeLocalStorageSize = 1000
      , localStoragePath     = storage
      , reportInterval       = 60
      }
    file     = VirtualFilePath (storage </> fromString "file")
    tooLarge = VirtualFilePath (storage </> fromString "too-large")
  (used, refused, givenBack, givenBackTooOften) <- runJobLocal' $ do
    nodes <- getJobNodes config
    withFileService config nodes $ \service -> do
      let
        node = case nodes of
          [onlyNode] -> onlyNode.address
          _          -> error $ "expected one node: " <> show nodes
        reserveInputs sizes = reserveFilesOnNode service (Map.fromList sizes) (Set.singleton file) node
        giveBack = try @_ @ErrorCall $
          decrementActiveFileUsages service (Set.singleton file) node
      lift $ do
        used <- sequence [reserveInputs [(file, 10)], reserveInputs [(file, 10)]]
        -- Exercise both responses of the local manager without depending on
        -- cleanup timing. A smaller reservation stands in for more free space.
        queue <- TPrioQueue.new (const ())
        changes <- liftIO newChangeNotifierIO
        lock <- liftIO mkExclusiveLock
        lastRefused <- liftIO $ newIORef False
        tasks <- newQueuedTasks [()]
        liftIO $ atomically $ mapM_ (TPrioQueue.write queue) tasks
        let request size =
              takeTask queue changes lock lastRefused (const $ pure True) $ \task -> do
                let sizes = Map.singleton (VirtualFilePath (storage </> fromString "output")) size
                response <- reserveFilesOnNode service sizes Set.empty node
                handleReservationReply node Nothing task (response, sizes)
        rejected <- request 2000
        first <- case rejected of
          Left (Just task) -> getTaskWait task
          _ -> liftIO $ throwIO $ AssertionFailed "the disk limit should leave the task queued"
        liftIO $ expect "the refused task records only a disk shortage" $
          Map.keys first.firstShortages == [LocalStorage]
        retried <- request 10
        case retried of
          Right task -> do
            wait <- getTaskWait task
            liftIO $ expect "the successful retry preserves the first disk refusal" $
              wait.firstShortages == first.firstShortages &&
              all (\time -> wait.queued <= time && time <= wait.taken) wait.firstShortages
          Left _ -> liftIO $ throwIO $ AssertionFailed "the retry should fit"
        refused <- reserveInputs [(file, 10), (tooLarge, 2000)]
        givenBack <- sequence [giveBack, giveBack]
        givenBackTooOften <- giveBack
        pure (used, refused, givenBack, givenBackTooOften)
  expect "a file is reserved for two tasks" $ all (== ReserveSuccess) used
  expect "a task whose files do not fit is refused" $ case refused of
    ReserveLimitExceeded _ _ -> True
    _                        -> False
  expect "a file is given back as often as it was reserved as an input" $ all succeeded givenBack
  expect "giving it back once more is an error: the refused task does not count" $
    failedWith "Negative usage count" givenBackTooOften
  putStrLn "All file usage tests passed."
  where
    succeeded = either (const False) (const True)
    failedWith message = \case
      Left (ErrorCall e) -> message `isInfixOf` e
      Right ()           -> False
