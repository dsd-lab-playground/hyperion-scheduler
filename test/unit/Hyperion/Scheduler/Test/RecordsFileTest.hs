{-# LANGUAGE DeriveAnyClass      #-}
{-# LANGUAGE DerivingStrategies  #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications    #-}

-- | bootstrap-compute #1672: task records written with each distinct resolver
-- once ('writeTaskRecords') read back as the records that were written
-- ('readTaskRecords'), typed or as JSON; records files from before, with no
-- resolvers file beside them, read as before. bootstrap-compute #1697: tasks
-- with a 'resolverKey' are written byte for byte as tasks without one. Uses a
-- temporary directory.
module Hyperion.Scheduler.Test.RecordsFileTest where

import Control.Exception                   (AssertionFailed (..), IOException,
                                            throwIO, try)
import Control.Monad                       (unless)
import Data.ByteString                     qualified as BS
import Data.ByteString.Char8               qualified as BS8
import Data.Aeson                          (FromJSON, ToJSON)
import Data.Aeson                          qualified as Aeson
import Data.Aeson.KeyMap                   qualified as KeyMap
import Data.Map.Strict                     (Map)
import Data.Map.Strict                     qualified as Map
import Data.Time                           (diffTimeToPicoseconds,
                                            getCurrentTime, utctDayTime)
import GHC.Generics                        (Generic)
import Hyperion.OsString                   (fromString)
import Hyperion.Scheduler.Stats            (RecordTask (..), TaskRecord (..),
                                            compactTaskRecordsFile,
                                            readTaskRecords, resolversFileFor,
                                            writeTaskRecords)
import Hyperion.Scheduler.Test.EstimateTest (estRecord)
import System.Directory                    (createDirectory, doesFileExist,
                                            getFileSize, getTemporaryDirectory,
                                            removeDirectoryRecursive)
import System.FilePath                     ((</>))

-- | A task shaped as a 'Hyperion.Scheduler.Task.Task.Task' encodes: a
-- @resolver@ field next to the key.
data ResTask = MkResTask
  { resolver :: Map String Int
  , key      :: Int
  }
  deriving stock (Eq, Show, Generic)
  deriving anyclass (ToJSON, FromJSON)

-- | Found from their JSON, as before #1697.
instance RecordTask ResTask

-- | A 'ResTask' with a 'resolverKey', as a
-- 'Hyperion.Scheduler.Task.WrappedTask.WrappedTask' made by
-- 'Hyperion.Scheduler.Task.Task.wrapTaskOf' has: here the resolver's salt.
data KeyedTask = MkKeyedTask
  { salt :: Int
  , res  :: ResTask
  }

instance ToJSON KeyedTask where
  toJSON t = Aeson.toJSON t.res

instance RecordTask KeyedTask where
  resolverKey t = Just (BS8.pack (show t.salt))

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | A large resolver, as the sampled block store's table makes one.
bigResolver :: Int -> Map String Int
bigResolver salt = Map.fromList [ ("entry" <> show i, i * salt) | i <- [1 .. 2000] ]

records :: [TaskRecord ResTask]
records = map (fmap (.res)) (keyedRecords id)

-- | The records, each task with the given key of its resolver's salt.
keyedRecords :: (Int -> Int) -> [TaskRecord KeyedTask]
keyedRecords keyOf =
  [ MkKeyedTask (keyOf sl) (MkResTask (bigResolver sl) k) <$ estRecord name 4 (Just 1024) 4096
  | (k, name, sl) <- [ (i, "A", 1) | i <- [1 .. 10] ]
                    <> [ (99, "B", 2) ]
                    <> [ (i, "A", 1) | i <- [11 .. 20] ]
                    <> [ (98, "B", 2) ]
  ]

runTest :: IO ()
runTest = do
  tmp <- getTemporaryDirectory
  -- A name of this run's own: the temporary directory may be shared.
  stamp <- show . diffTimeToPicoseconds . utctDayTime <$> getCurrentTime
  let dir = tmp </> ("hyperion-scheduler-records-file-test-" <> stamp)
  () <$ try @IOException (removeDirectoryRecursive dir)
  createDirectory dir
  let
    file = dir </> "task_records_x_1.json"
    resolversFile = dir </> "task_resolvers_x_1.json"
    oldFile = dir </> "task_records_old_1.json"
  expect "the resolvers file is named beside the records file" $
    resolversFileFor (fromString file) == fromString resolversFile
  expect "another name gets resolvers_ before it" $
    resolversFileFor (fromString (dir </> "r.json")) == fromString (dir </> "resolvers_r.json")

  writeTaskRecords (fromString file) records
  hasResolvers <- doesFileExist resolversFile
  expect "a resolvers file is written beside the records" hasResolvers
  table <- Aeson.eitherDecodeFileStrict @(Map String Aeson.Value) resolversFile
  expect "it holds each distinct resolver once" $ fmap Map.size table == Right 2

  -- The records file is still a JSON list of records; only the resolver changed.
  raw <- Aeson.eitherDecodeFileStrict @[Aeson.Value] file
  expect "the records file is a list with a record per task" $
    fmap length raw == Right (length records)
  expect "every field but the resolver is as before" $
    fmap (map dropResolver) raw == Right (map (dropResolver . Aeson.toJSON) records)

  typed <- readTaskRecords @_ @ResTask [fromString file]
  expect "typed records read back equal to what was written" $ typed == records
  asJson <- readTaskRecords @_ @Aeson.Value [fromString file]
  expect "records read back as JSON equal the records' JSON" $
    map Aeson.toJSON asJson == map Aeson.toJSON records

  -- #1697: tasks with a resolver key write the same files, byte for byte.
  let keyedFile = dir </> "task_records_k_1.json"
      keyedResolvers = dir </> "task_resolvers_k_1.json"
  writeTaskRecords (fromString keyedFile) (keyedRecords id)
  sameRecords <- (==) <$> BS.readFile file <*> BS.readFile keyedFile
  sameResolvers <- (==) <$> BS.readFile resolversFile <*> BS.readFile keyedResolvers
  expect "records of keyed tasks are byte-identical to records found from JSON" sameRecords
  expect "so is their resolvers file" sameResolvers
  -- The keys are used: one key for both resolvers gives every task the first
  -- resolver's reference, which is then the only one in the table.
  writeTaskRecords (fromString keyedFile) (keyedRecords (const 0))
  wrong <- (==) <$> BS.readFile file <*> BS.readFile keyedFile
  expect "a key shared by different resolvers changes the records (the keys are used)" $ not wrong
  wrongTable <- Aeson.eitherDecodeFileStrict @(Map String Aeson.Value) keyedResolvers
  expect "and leaves one resolver in the table" $ fmap Map.size wrongTable == Right 1

  -- A records file from before #1672: no resolvers file beside it.
  Aeson.encodeFile oldFile records
  old <- readTaskRecords @_ @ResTask [fromString oldFile]
  expect "a records file with no resolvers file reads as before" $ old == records
  newSize <- (+) <$> getFileSize file <*> getFileSize resolversFile
  oldSize <- getFileSize oldFile
  expect "records with a shared resolver take less space" $ newSize * 5 < oldSize

  -- Compacting such a file in place.
  compacted <- compactTaskRecordsFile (fromString oldFile)
  expect "a records file from before is compacted" compacted
  compactedSize <- (+) <$> getFileSize oldFile
                       <*> getFileSize (dir </> "task_resolvers_old_1.json")
  expect "a compacted file is as small as one written so" $ compactedSize == newSize
  again <- readTaskRecords @_ @ResTask [fromString oldFile]
  expect "a compacted file reads back the same records" $ again == records
  twice <- compactTaskRecordsFile (fromString oldFile)
  expect "a file with a resolvers file is not compacted again" $ not twice
  -- Halfway through compacting: the resolvers file written, the records not
  -- yet. The full resolvers are read as they are.
  Aeson.encodeFile oldFile records
  halfway <- readTaskRecords @_ @ResTask [fromString oldFile]
  expect "full resolvers beside a resolvers file read as they are" $ halfway == records

  -- A planted change in the resolvers file changes what is read.
  case table of
    Left e -> throwIO (AssertionFailed e)
    Right t -> do
      Aeson.encodeFile resolversFile (Map.map (const (Aeson.Number 0)) t)
      planted <- readTaskRecords @_ @Aeson.Value [fromString file]
      expect "a changed resolver is read back changed" $
        map Aeson.toJSON planted /= map Aeson.toJSON records
      Aeson.encodeFile resolversFile (Map.deleteMin t)
      missing <- readTaskRecords @_ @Aeson.Value [fromString file]
      expect "a file whose resolver is missing is skipped, not misread" $ null missing
  removeDirectoryRecursive dir
  putStrLn "All RecordsFile tests passed."
  where
    dropResolver (Aeson.Object o) =
      Aeson.Object (maybe o (\t -> KeyMap.insert "task" (dropIn t) o) (KeyMap.lookup "task" o))
    dropResolver v = v
    dropIn (Aeson.Object t) = Aeson.Object (KeyMap.delete "resolver" t)
    dropIn v = v
