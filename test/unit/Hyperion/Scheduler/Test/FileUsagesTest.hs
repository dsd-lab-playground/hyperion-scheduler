{-# LANGUAGE LambdaCase          #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | The counts of tasks using a node's files: a change that the node's file
-- manager refuses is an error, and is not passed over. Runs a local 'Job' with
-- a file service, and uses a temporary directory.
module Hyperion.Scheduler.Test.FileUsagesTest (runTest) where

import Control.Exception              (AssertionFailed (..), ErrorCall (..),
                                       throwIO)
import Control.Monad                  (unless)
import Control.Monad.Catch            (try)
import Control.Monad.Reader           (lift)
import Data.List                      (isInfixOf)
import Data.Map.Strict                qualified as Map
import Data.Set                       qualified as Set
import Hyperion.Job                   (runJobLocal')
import Hyperion.OsPath                ((</>))
import Hyperion.OsString              (fromString)
import Hyperion.Scheduler.Config      (Config (..))
import Hyperion.Scheduler.FilePath    (VirtualFilePath (..))
import Hyperion.Scheduler.FileService (Response (..), decrementActiveFileUsages,
                                       reserveFilesOnNode, withFileService)
import Hyperion.Scheduler.RemoteUtil  (getJobNodes)
import Hyperion.Scheduler.Types       (Node (address))
import System.Directory               (createDirectoryIfMissing,
                                       getTemporaryDirectory)
import System.FilePath                qualified as FilePath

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
