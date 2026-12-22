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
                                       incrementActiveFileUsages,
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
    reserved = VirtualFilePath (storage </> fromString "reserved")
    unknown  = VirtualFilePath (storage </> fromString "unknown")
  (reservation, usedOnce, usedTwice, givenBackTooOften, usedUnknown) <- runJobLocal' $ do
    nodes <- getJobNodes config
    withFileService config nodes $ \service -> do
      let
        node = case nodes of
          [onlyNode] -> onlyNode.address
          _          -> error $ "expected one node: " <> show nodes
        useAll files = try @_ @ErrorCall $
          incrementActiveFileUsages service (Set.fromList files) node
        use file = useAll [file]
        giveBack file = try @_ @ErrorCall $
          decrementActiveFileUsages service (Set.singleton file) node
      lift $ do
        reservation <- reserveFilesOnNode service (Map.singleton reserved 10) node
        usedOnce <- sequence [use reserved, giveBack reserved]
        givenBackTooOften <- giveBack reserved
        usedUnknown <- use unknown
        -- The refused changes have left the count at zero.
        usedTwice <- sequence [use reserved, use reserved, giveBack reserved, giveBack reserved]
        usedBoth <- useAll [reserved, unknown]
        givenBackAtEnd <- giveBack reserved
        pure
          ( reservation, usedOnce, usedTwice
          , [givenBackTooOften, givenBackAtEnd], [usedUnknown, usedBoth] )
  expect "a file is reserved" $ reservation == ReserveSuccess
  expect "a file is used and given back" $ all succeeded usedOnce
  expect "giving back a file that no task uses is an error" $
    all (failedWith "Negative usage count") givenBackTooOften
  expect "using a file that the node does not have is an error, also among others" $
    all (failedWith "unknown file") usedUnknown
  expect "a refused change leaves the count as it was" $ all succeeded usedTwice
  putStrLn "All file usage tests passed."
  where
    succeeded = either (const False) (const True)
    failedWith message = \case
      Left (ErrorCall e) -> message `isInfixOf` e
      Right ()           -> False
