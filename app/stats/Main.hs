{-# LANGUAGE LambdaCase #-}

-- | Tools for task statistics files.
module Main (main) where

import Hyperion.OsString   (encodeUtf)
import Control.Monad       (forM_)
import Hyperion.Scheduler  (compactTaskRecordsFile, mergeStatFiles)
import Options.Applicative

data Command = Merge FilePath [FilePath] | CompactRecords [FilePath]

main :: IO ()
main = execParser (info (commands <**> helper) (progDesc "Tools for task statistics files")) >>= \case
  Merge out statFiles -> do
    out' <- encodeUtf out
    statFiles' <- traverse encodeUtf statFiles
    mergeStatFiles out' statFiles'
  CompactRecords files -> forM_ files $ \file -> do
    done <- compactTaskRecordsFile =<< encodeUtf file
    putStrLn $ (if done then "compacted: " else "already has its resolvers file: ") <> file
  where
    commands = hsubparser $
      command "merge" (info merge (progDesc "Merge statistics files into one"))
      <> command "compact-records" (info compact (progDesc
           "Rewrite task records files written before bootstrap-compute #1672 \
           \in place, with each distinct resolver once in a task_resolvers_ \
           \file beside each"))
    merge = Merge
      <$> strOption (short 'o' <> long "output" <> metavar "FILE" <> help "The merged file")
      <*> some (strArgument (metavar "FILE..." <> help "Statistics files to merge"))
    compact = CompactRecords
      <$> some (strArgument (metavar "FILE..." <> help "task_records_*.json files"))
